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
        # Independent per-group validation: reverse bad group (gemini incomplete, 3p complete)
        # keeps 3p verified while marking gemini unverified.
        frame = quota_frame(self.now)
        frame["data"]["groups"][0]["buckets"].pop()
        self.client._get.return_value = frame
        partial = self.adapter.read_quota()
        self.assertEqual(partial.status, "observed")
        self.adapter.snapshot = partial
        self.assertEqual(self.adapter.verified_meters(), ["3p"])
        self.assertEqual(self.adapter.read_quota(MeterScope("antigravity", "gemini")).reason,
                         "antigravity_quota_windows_unverified")
        self.assertEqual(self.adapter.read_quota(MeterScope("antigravity", "3p")).status, "available")

        # Live VPS shape: gemini complete, 3p omits resetTime -> gemini remains verified.
        live_shape = quota_frame(self.now, five_hour=0.75, weekly=0.5)
        for bucket in live_shape["data"]["groups"][1]["buckets"]:
            del bucket["resetTime"]
        self.client._get.return_value = live_shape
        live_snap = self.adapter.read_quota()
        self.assertEqual(live_snap.status, "observed")
        self.adapter.snapshot = live_snap
        self.assertEqual(self.adapter.verified_meters(), ["gemini"])
        self.assertEqual(self.adapter.read_quota(MeterScope("antigravity", "3p")).reason,
                         "antigravity_quota_reset_unverified")

        # Both groups invalid -> whole snapshot is unknown.
        both_bad = quota_frame(self.now)
        both_bad["data"]["groups"][0]["buckets"].pop()
        del both_bad["data"]["groups"][1]["buckets"][0]["resetTime"]
        self.client._get.return_value = both_bad
        self.assertEqual(self.adapter.read_quota().status, "unknown")
        self.assertEqual(self.adapter.read_quota().reason, "antigravity_quota_windows_unverified")

        # Duplicate ID or cross-group conflict still fails the whole response.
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

    def test_first_turn_zero_step_and_large_transcript_are_verified_without_false_match(self):
        from cloudcli_autoresume.providers.antigravity import resume_target

        with TemporaryDirectory() as directory:
            root = Path(directory)
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute(
                    "CREATE TABLE conversation_summaries (conversation_id, workspace_uris, "
                    "last_user_input_step_index, not_fully_idle, killed, app_data_dir)"
                )
                connection.execute(
                    "INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?)",
                    (self.session.provider_id, json.dumps(["file:///test/project"]), -1, 0, 0, root.name),
                )
            # Without a transcript, -1 remains None (unstarted conversation).
            self.assertIsNone(inspect_native(root, self.session)["native_user_step"])

            # With a single USER_INPUT at step 0 followed by >512 KiB of tool steps, step 0 is recovered
            # and both resume_target and confirm_resume succeed across the >512 KiB gap.
            log = root / "brain" / self.session.provider_id / ".system_generated/logs/transcript.jsonl"
            log.parent.mkdir(parents=True)
            filler_line = json.dumps({"type": "TOOL_CALL", "step_index": 5, "summary": "x" * 4096}) + "\n"
            with log.open("w") as stream:
                stream.write(json.dumps({"type": "USER_INPUT", "step_index": 0, "content": "initial"}) + "\n")
                stream.write(
                    json.dumps({"type": "PLANNER_RESPONSE", "step_index": 1, "model": "gemini-4-neon-high"}) + "\n"
                )
                for _ in range(150):
                    stream.write(filler_line)
            self.assertGreater(log.stat().st_size, 512 * 1024)
            self.assertEqual(inspect_native(root, self.session)["native_user_step"], 0)

            idle_session = replace(self.session, running=False, archived=False, background_active=False)
            self.client.session_state.return_value = idle_session
            active_payload = {
                "sessionId": self.session.app_id,
                "provider": "antigravity",
                "source": "session",
                "model": "gemini-4-neon",
                "effort": "high",
                "permissionMode": "bypassPermissions",
                "lastTurnProvenance": {
                    "sessionId": self.session.app_id,
                    "nativeId": self.session.provider_id,
                    "projectPath": self.session.project_path,
                    "nativeStep": 0,
                    "nativeModel": "gemini-4-neon-high",
                    "permissionMode": "bypassPermissions",
                    "skipPermissions": True,
                    "unrestrictedRevoked": False,
                },
            }
            self.client._data.return_value = active_payload
            runtime = SimpleNamespace(native_root=root)
            target = resume_target(self.client, runtime, self.session.app_id)
            self.assertTrue(target.settings_verified)
            self.assertEqual(target.effective_options["native_step"], 0)

            # Once a resumed turn (step 160) lands after the >512 KiB first turn, confirm_resume anchors on step 0.
            message = "continue\n\n[CloudCLIAutoResume:" + "c" * 32 + "]"
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute(
                    "UPDATE conversation_summaries SET last_user_input_step_index = 160 WHERE conversation_id = ?",
                    (self.session.provider_id,),
                )
            with log.open("a") as stream:
                stream.write(
                    json.dumps({
                        "type": "USER_INPUT",
                        "step_index": 160,
                        "content": message,
                        "created_at": datetime.fromtimestamp(self.now, UTC).isoformat(),
                    })
                    + "\n"
                )
                stream.write(
                    json.dumps({"type": "PLANNER_RESPONSE", "step_index": 161, "model": "gemini-4-neon-high"}) + "\n"
                )
            active_payload["lastTurnProvenance"]["nativeStep"] = 160
            active_payload["recentTurnProvenance"] = [dict(active_payload["lastTurnProvenance"])]
            self.assertEqual(confirm_resume(self.client, runtime, target, self.now, message), self.now)

            # If conversation_summaries.db were still -1 while transcript already had [0, 160], inspect_native returns None.
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute(
                    "UPDATE conversation_summaries SET last_user_input_step_index = -1 WHERE conversation_id = ?",
                    (self.session.provider_id,),
                )
            self.assertIsNone(inspect_native(root, self.session)["native_user_step"])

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

    def test_bypass_permissions_end_to_end_lifecycle_and_negative_guards(self):
        from cloudcli_autoresume.providers.antigravity import STRUCTURED_QUOTA_ERROR_CODE, resume_target

        with TemporaryDirectory() as directory:
            root = Path(directory)
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute(
                    "CREATE TABLE conversation_summaries (conversation_id, workspace_uris, "
                    "last_user_input_step_index, not_fully_idle, killed, app_data_dir)"
                )
                connection.execute(
                    "INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?)",
                    (self.session.provider_id, json.dumps(["file:///test/project"]), 17, 0, 0, root.name),
                )
            log = root / "brain" / self.session.provider_id / ".system_generated/logs/transcript.jsonl"
            log.parent.mkdir(parents=True)
            log.write_text(
                json.dumps({"type": "USER_INPUT", "step_index": 17, "content": "synthetic"}) + "\n"
                + json.dumps({"type": "PLANNER_RESPONSE", "step_index": 18, "model": "gemini-4-neon-high"}) + "\n"
            )
            idle_session = replace(self.session, running=False, archived=False, background_active=False)
            self.client.session_state.return_value = idle_session
            runtime = Mock()
            runtime.native_root = root
            facts_new = {"status": "verified", "strict_resume": True, "strict_unrestricted_resume": True}
            facts_old = {"status": "verified", "strict_resume": True, "strict_unrestricted_resume": False}
            runtime.inspect.return_value = facts_new

            # 1. Missing provenance blocks bypassPermissions resume_target (prevents fake UI escalation).
            active_model_payload = {
                "sessionId": self.session.app_id, "provider": "antigravity", "source": "session",
                "model": "gemini-4-neon", "effort": "high", "permissionMode": "bypassPermissions",
            }
            self.client._data.side_effect = lambda path: (
                active_model_payload if path.endswith("/active-model") else model_catalog()
            )
            unproven = resume_target(self.client, runtime, self.session.app_id)
            self.assertFalse(unproven.settings_verified)
            self.assertEqual(unproven.settings_reason, "antigravity_bypass_provenance_unverified")

            # 2. Fake UI escalation on an acceptEdits provenance row is rejected.
            active_model_payload["lastTurnProvenance"] = {
                "sessionId": self.session.app_id,
                "nativeId": self.session.provider_id,
                "projectPath": self.session.project_path,
                "nativeStep": 17,
                "nativeModel": "gemini-4-neon-high",
                "permissionMode": "acceptEdits",
                "skipPermissions": False,
                "unrestrictedRevoked": False,
            }
            escalated = resume_target(self.client, runtime, self.session.app_id)
            self.assertFalse(escalated.settings_verified)
            self.assertEqual(escalated.settings_reason, "antigravity_bypass_provenance_unverified")

            # 3. Genuine bypassPermissions provenance verifies and queues, survives restart, and resumes once.
            active_model_payload["lastTurnProvenance"] = {
                "sessionId": self.session.app_id,
                "nativeId": self.session.provider_id,
                "projectPath": self.session.project_path,
                "nativeStep": 17,
                "nativeModel": "gemini-4-neon-high",
                "permissionMode": "bypassPermissions",
                "skipPermissions": True,
                "unrestrictedRevoked": False,
            }
            verified_target = resume_target(self.client, runtime, self.session.app_id)
            self.assertTrue(verified_target.settings_verified)
            self.assertEqual(verified_target.permission_mode, "bypassPermissions")
            self.assertIs(verified_target.effective_options["skip_permissions"], True)

            # Old fork without strict_unrestricted_resume pauses cleanly before opening socket.
            req_id = "b" * 32
            msg = f"continue\n\n[CloudCLIAutoResume:{req_id}]"
            runtime.inspect.return_value = facts_old
            old_receipt = send_resume(self.client, runtime, None, facts_old, verified_target, msg, 1)
            self.assertEqual((old_receipt.status, old_receipt.reason),
                             ("not_sent", "antigravity_strict_unrestricted_unavailable"))
            self.client._open_socket.assert_not_called()

            # Full scheduler lifecycle (structured_auto + restart + 3p missing resetTime + single send + confirm).
            runtime.inspect.return_value = facts_new
            store = StateStore(root / "state")
            auto_adapter = AntigravityAdapter(
                self.client, clock=lambda: self.now, interruption_policy="structured_auto",
            )
            live_quota = quota_frame(self.now, five_hour=0.0, weekly=0.5)
            for b in live_quota["data"]["groups"][1]["buckets"]:
                del b["resetTime"]
            self.client._get.return_value = live_quota
            auto_adapter.snapshot = auto_adapter.read_quota()

            # Default operator_attested adapter ignores structured error_code, while structured_auto queues it.
            structured_event = RunEvent(
                verified_target, "failed", self.now, run_id="fork-run-1",
                turn_id=verified_target.latest_turn_id, coverage_complete=True,
                error_code=STRUCTURED_QUOTA_ERROR_CODE,
                bucket_ids=("gemini-5h", "gemini-weekly"), confirmed=True,
            )
            self.assertFalse(self.adapter.classify_terminal(structured_event).resumable)
            self.assertEqual(auto_adapter.classify_terminal(structured_event).source, "structured_auto")

            cfg = Config(antigravity_interruption_policy="structured_auto", notification_delay=0)
            sched = Scheduler(store, cfg, {"antigravity": auto_adapter},
                              lambda aid: resume_target(self.client, runtime, aid), clock=lambda: self.now)
            sched.record_observations(SimpleNamespace(cursors={}, events=[structured_event], discovery={}))
            tasks = list(store.read()["tasks"].values())
            self.assertEqual(len(tasks), 1)
            task_id = tasks[0]["task_id"]
            self.assertEqual(tasks[0]["status"], "waiting_quota")

            # Sidecar restart while quota still limited.
            self.now += 60
            sched = Scheduler(StateStore(root / "state"), cfg, {"antigravity": auto_adapter},
                              lambda aid: resume_target(self.client, runtime, aid), clock=lambda: self.now)
            sched.tick()
            self.assertEqual(store.read()["tasks"][task_id]["status"], "waiting_quota")

            # Quota recovers on both Gemini windows (3p still missing resetTime).
            self.now += 60
            recovered_quota = quota_frame(self.now, five_hour=1.0, weekly=0.5)
            for b in recovered_quota["data"]["groups"][1]["buckets"]:
                del b["resetTime"]
            self.client._get.return_value = recovered_quota
            auto_adapter.snapshot = auto_adapter.read_quota()
            sched.tick()
            self.assertEqual(store.read()["tasks"][task_id]["status"], "ready")

            socket = self.client._open_socket.return_value
            def accept_strict(**_):
                sent_frame = json.loads(socket.send.call_args.args[0])
                req = sent_frame["strictAntigravityResume"]["requestId"]
                self.assertEqual(sent_frame["options"]["permissionMode"], "bypassPermissions")
                self.assertEqual(sent_frame["strictAntigravityResume"]["permissionMode"], "bypassPermissions")
                return json.dumps({
                    "kind": "strict_resume_accepted", "sessionId": self.session.app_id,
                    "requestId": req, "nativeId": self.session.provider_id, "runId": "fork-run-2",
                })
            socket.recv.side_effect = accept_strict
            claimed_req = sched.dispatch_next(
                lambda _: True,
                lambda orig, text: send_resume(self.client, runtime, None, facts_new, orig, text, 1),
            )
            self.assertIsNotNone(claimed_req)
            self.assertEqual(store.read()["tasks"][task_id]["status"], "accepted")

            # Write successor native turn in transcript; before provenance updates to step 20, confirm waits.
            resumed_msg = f"{cfg.resume_prompt.strip()}\n\n[CloudCLIAutoResume:{claimed_req}]"
            log.write_text(
                json.dumps({"type": "USER_INPUT", "step_index": 17, "content": "synthetic"}) + "\n"
                + json.dumps({"type": "PLANNER_RESPONSE", "step_index": 18, "model": "gemini-4-neon-high"}) + "\n"
                + json.dumps({
                    "type": "USER_INPUT", "step_index": 20, "content": resumed_msg,
                    "created_at": datetime.fromtimestamp(self.now, UTC).isoformat(),
                }) + "\n"
                + json.dumps({"type": "PLANNER_RESPONSE", "step_index": 21, "model": "gemini-4-neon-high"}) + "\n"
            )
            self.assertIsNone(confirm_resume(self.client, runtime, verified_target, self.now, resumed_msg))

            # If successor turn somehow ran sandboxed (`skipPermissions: False`), confirm flags mismatch.
            active_model_payload["lastTurnProvenance"] = {
                **active_model_payload["lastTurnProvenance"],
                "nativeStep": 20, "permissionMode": "acceptEdits", "skipPermissions": False,
            }
            self.assertEqual(
                confirm_resume(self.client, runtime, verified_target, self.now, resumed_msg),
                "antigravity_native_permission_changed",
            )

            # Matching successor provenance (`nativeStep: 20, skipPermissions: True`) confirms resumed,
            # even if a subsequent user turn (`step 25`) has already advanced `lastTurnProvenance` while
            # `recentTurnProvenance` retains step 20!
            log.write_text(
                log.read_text()
                + json.dumps({
                    "type": "USER_INPUT", "step_index": 25, "content": "follow-up turn",
                    "created_at": datetime.fromtimestamp(self.now + 5, UTC).isoformat(),
                }) + "\n"
            )
            step20_prov = {
                **active_model_payload["lastTurnProvenance"],
                "nativeStep": 20, "permissionMode": "bypassPermissions", "skipPermissions": True,
            }
            step25_prov = {
                **active_model_payload["lastTurnProvenance"],
                "nativeStep": 25, "permissionMode": "acceptEdits", "skipPermissions": False,
            }
            active_model_payload["lastTurnProvenance"] = step25_prov
            active_model_payload["recentTurnProvenance"] = [step25_prov, step20_prov]
            sched.confirm_dispatches(lambda *args: confirm_resume(self.client, runtime, *args))
            self.assertEqual(store.read()["tasks"][task_id]["status"], "resumed")
            self.assertEqual(store.read()["tasks"][task_id]["reason"], "native_run_confirmed")
            active_model_payload["lastTurnProvenance"] = step20_prov
            active_model_payload.pop("recentTurnProvenance", None)

            # 4. Revoking unrestricted permission during wait (even if toggled back) stops in needs_attention.
            with sqlite3.connect(root / "conversation_summaries.db") as connection:
                connection.execute("UPDATE conversation_summaries SET last_user_input_step_index = 20")
            verified_20 = resume_target(self.client, runtime, self.session.app_id)
            self.assertTrue(verified_20.settings_verified)
            revoked_event = RunEvent(
                verified_20, "failed", self.now + 10, run_id="fork-run-3",
                turn_id=verified_20.latest_turn_id, coverage_complete=True,
                error_code="operator_attested_quota",
                bucket_ids=("gemini-5h", "gemini-weekly"), confirmed=True,
            )
            with store.edit() as st:
                revoked_task = sched.record_manual_interruption(st, revoked_event)
            active_model_payload["lastTurnProvenance"]["unrestrictedRevoked"] = True
            self.now += 70
            sched.tick()
            self.assertEqual(store.read()["tasks"][revoked_task["task_id"]]["status"], "needs_attention")
            self.assertEqual(
                store.read()["tasks"][revoked_task["task_id"]]["reason"],
                "antigravity_bypass_provenance_unverified",
            )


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
        live_quota = quota_frame(antigravity.time.time(), five_hour=1.0, weekly=1.0)
        for b in live_quota["data"]["groups"][1]["buckets"]:
            del b["resetTime"]
        client._get.return_value = live_quota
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

        # auto_ready stays False when quota is unknown, and becomes True only when strict_resume + verified_meters hold.
        strict_facts = {**self.facts, "strict_resume": True, "strict_unrestricted_resume": True}
        diag_no_quota = antigravity._runtime_diagnostic(self.store.read(), strict_facts)
        self.assertTrue(diag_no_quota["strict_resume_ready"])
        self.assertTrue(diag_no_quota["strict_unrestricted_ready"])
        self.assertFalse(diag_no_quota["auto_ready"])
        adapter = AntigravityAdapter(client)
        adapter.snapshot = adapter.read_quota()
        diag_with_gemini = antigravity._runtime_diagnostic(
            self.store.read(), strict_facts, snapshot=adapter.snapshot, now=antigravity.time.time(),
        )
        self.assertTrue(diag_with_gemini["auto_ready"])
        self.assertEqual(diag_with_gemini["verified_meters"], ["gemini"])
        self.assertEqual(diag_with_gemini["unverified_meters"]["3p"], "antigravity_quota_reset_unverified")

        # Idle freshness window keeps auto_ready True at +300s (< idle_quota_interval=900s) when no tasks wait,
        # while strict_freshness=True (check --auto-ready) requires < quota_freshness (120s).
        now_idle = adapter.snapshot.observed_at + 300
        idle_state = self.store.read()
        idle_state["tasks"] = {}
        self.assertTrue(
            antigravity._runtime_diagnostic(
                idle_state, strict_facts, config=self.config, snapshot=adapter.snapshot, now=now_idle,
            )["auto_ready"]
        )
        self.assertFalse(
            antigravity._runtime_diagnostic(
                idle_state, strict_facts, config=self.config, snapshot=adapter.snapshot,
                now=now_idle, strict_freshness=True,
            )["auto_ready"]
        )

    def test_observe_fork_pauses_bypass_on_old_fork_and_alerts_unqueueable_structured_auto(self):
        from cloudcli_autoresume.cloudcli import ObservationBatch
        from cloudcli_autoresume.providers.antigravity import STRUCTURED_QUOTA_ERROR_CODE

        now = antigravity.time.time()
        token_file = self.store.directory.parent / "fork-test.jwt"
        token_file.touch(mode=0o600)
        token_file.write_text("fork.synthetic.jwt\n")

        bypass_session = Session(
            "app-bypass", "antigravity", "project", "project", "/test/project", "app-bypass",
            provider_id="11111111-1111-1111-1111-111111111111", model="gemini-4-neon", effort="high",
            permission_mode="bypassPermissions", scope=MeterScope("antigravity", "gemini"),
            effective_options={"native_model": "gemini-4-neon-high", "native_step": 17, "skip_permissions": True},
            latest_turn_id="agy:11111111-1111-1111-1111-111111111111:17", latest_status="failed",
            running=False, archived=False, background_active=False, settings_verified=True,
        )
        third_party_session = Session(
            "app-3p", "antigravity", "project", "project", "/test/project", "app-3p",
            provider_id="22222222-2222-2222-2222-222222222222", model="claude-4-sonnet", effort="high",
            permission_mode="acceptEdits", scope=MeterScope("antigravity", "3p"),
            effective_options={"native_model": "claude-4-sonnet-high", "native_step": 5},
            latest_turn_id="agy:22222222-2222-2222-2222-222222222222:5", latest_status="failed",
            running=False, archived=False, background_active=False, settings_verified=True,
        )
        live_quota = quota_frame(now, five_hour=1.0, weekly=1.0)
        for b in live_quota["data"]["groups"][1]["buckets"]:
            del b["resetTime"]

        # Pre-seed a queued `ready` bypassPermissions task and run observe_fork against an OLD fork
        # (`strict_resume=True`, `strict_unrestricted_resume=False`): task must stay `ready` (paused), NOT fail!
        seed_adapter = AntigravityAdapter(Mock(_get=Mock(return_value=live_quota)))
        seed_adapter.snapshot = seed_adapter.read_quota()
        seed_sched = Scheduler(self.store, self.config, {"antigravity": seed_adapter}, lambda _: bypass_session)
        with self.store.edit() as st:
            st["auto_since"] = now - 10
            queued = seed_sched.record_manual_interruption(
                st,
                RunEvent(
                    bypass_session, "failed", now - 5, run_id=bypass_session.latest_turn_id,
                    turn_id=bypass_session.latest_turn_id, coverage_complete=True,
                    error_code="operator_attested_quota",
                    bucket_ids=("gemini-5h", "gemini-weekly"), confirmed=True,
                ),
            )
            task_id = queued["task_id"]
        seed_sched.tick()
        self.assertEqual(self.store.read()["tasks"][task_id]["status"], "ready")

        old_fork_facts = {**self.facts, "strict_resume": True, "strict_unrestricted_resume": False}
        structured_3p_event = RunEvent(
            replace(third_party_session, settings_verified=False, scope=None),
            "failed", now + 1, run_id="fork-run-3p", coverage_complete=True,
            error_code=STRUCTURED_QUOTA_ERROR_CODE,
        )
        client = Mock()
        client._get.return_value = live_quota
        client.poll.return_value = ObservationBatch(cursors={}, events=[structured_3p_event], discovery={})

        cfg = replace(self.config, antigravity_interruption_policy="structured_auto", wechat_enabled=False)
        targets = {"app-bypass": bypass_session, "app-3p": third_party_session}
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", return_value=client),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=old_fork_facts),
            patch.object(antigravity, "resume_target", side_effect=lambda _c, _r, aid: targets.get(aid)),
            patch.object(antigravity, "supported_model", return_value=True),
            patch.object(antigravity, "inspect_native", return_value={"mapping": "matched"}),
            patch.object(antigravity, "send_resume") as mock_send,
        ):
            antigravity.observe_fork(cfg, self.store, True, "auto")
            mock_send.assert_not_called()

        after = self.store.read()["tasks"]
        # 1. Queued bypassPermissions task stayed `ready` (paused on old fork, NOT killed to needs_attention!).
        self.assertEqual(after[task_id]["status"], "ready")
        # 2. Structured 3p quota failure (where 3p lacks resetTime) routed to pre-queue `needs_attention`, NOT `observed`!
        other_tasks = [t for tid, t in after.items() if tid != task_id]
        self.assertEqual(len(other_tasks), 1)
        self.assertEqual(other_tasks[0]["status"], "needs_attention")
        self.assertEqual(other_tasks[0]["failure_stage"], "pre_queue")
        self.assertEqual(other_tasks[0]["reason"], "antigravity_quota_reset_unverified")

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
