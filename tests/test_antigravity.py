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
            error_code=STRUCTURED_QUOTA_ERROR_CODE, native_step=5,
        )
        client = Mock()
        client._get.return_value = live_quota
        client.poll.return_value = ObservationBatch(cursors={}, events=[structured_3p_event], discovery={})

        cfg = replace(self.config, antigravity_interruption_policy="structured_auto", wechat_enabled=False)
        targets = {"app-bypass": bypass_session, "app-3p": third_party_session}

        # Part A: On an unpatched fork (`structured_quota` absent/False), effective policy degrades to
        # `operator_attested` with explicit evidence gap `antigravity_structured_quota_unavailable`.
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

        unpatched_state = self.store.read()
        self.assertEqual(unpatched_state["discovery"]["interruption_policy"], "structured_auto")
        self.assertEqual(unpatched_state["discovery"]["effective_interruption_policy"], "operator_attested")
        self.assertFalse(unpatched_state["discovery"]["structured_quota_ready"])
        self.assertIn("antigravity_structured_quota_unavailable", unpatched_state["discovery"]["evidence_gaps"])
        self.assertEqual(unpatched_state["tasks"][task_id]["status"], "ready")

        # Part B: On a structured-quota-capable fork (`structured_quota=True`) that still lacks
        # `strict_unrestricted_resume`, bypassPermissions remains paused (`ready`) while 3p missing
        # resetTime routes to pre-queue `needs_attention`.
        structured_old_bypass_facts = {**old_fork_facts, "structured_quota": True, "process": ["boot", 102, 29]}
        structured_3p_event_2 = replace(structured_3p_event, run_id="fork-run-3p-v2", observed_at=now + 2)
        client.poll.return_value = ObservationBatch(cursors={}, events=[structured_3p_event_2], discovery={})
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", return_value=client),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=structured_old_bypass_facts),
            patch.object(antigravity, "resume_target", side_effect=lambda _c, _r, aid: targets.get(aid)),
            patch.object(antigravity, "classify_native_turn_error", return_value=STRUCTURED_QUOTA_ERROR_CODE),
            patch.object(antigravity, "supported_model", return_value=True),
            patch.object(antigravity, "inspect_native", return_value={"mapping": "matched"}),
            patch.object(antigravity, "send_resume") as mock_send,
        ):
            antigravity.observe_fork(cfg, self.store, True, "auto")
            mock_send.assert_not_called()

        after = self.store.read()["tasks"]
        # 1. Queued bypassPermissions task stayed `ready` (paused on old fork, NOT killed to needs_attention!).
        self.assertEqual(after[task_id]["status"], "ready")
        # 2. Structured 3p quota failure (where 3p lacks resetTime) routed to pre-queue `needs_attention`!
        attention_tasks = [t for tid, t in after.items() if tid != task_id and t["status"] == "needs_attention"]
        self.assertEqual(len(attention_tasks), 1)
        self.assertEqual(attention_tasks[0]["failure_stage"], "pre_queue")
        self.assertEqual(attention_tasks[0]["reason"], "antigravity_quota_reset_unverified")

    def test_fork_inspect_startup_retry_error_classification_and_check_mode_clarity(self):
        from cloudcli_autoresume.providers.antigravity import _FORK_MODULES, ForkRuntime

        with TemporaryDirectory() as tmp:
            home = Path(tmp)
            app = home / "services/cloudcli-antigravity/app"
            state_dir = home / "services/cloudcli-antigravity/state"
            native_dir = home / ".gemini/antigravity-cli"
            bin_dir = home / ".local/bin"
            for folder in (app, state_dir, native_dir, bin_dir):
                folder.mkdir(parents=True)
            (state_dir / "auth.db").write_text("sqlite")
            (app / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.29.1"}))
            server_dir = app / "dist-server/server"
            for module in _FORK_MODULES:
                target_file = server_dir / module
                target_file.parent.mkdir(parents=True, exist_ok=True)
                target_file.write_text("// stub\n")
            agy_bin = bin_dir / "agy"
            agy_bin.write_text("#!/bin/sh\necho 1.5.31\n")
            agy_bin.chmod(0o700)

            rt = ForkRuntime(home)
            pub = Mock()

            # 1. Genuine missing entry point -> fork_layout_unavailable.
            (server_dir / "index.js").unlink()
            self.assertEqual(rt.inspect(pub)["status"], "fork_layout_unavailable")
            (server_dir / "index.js").write_text("// stub\n")

            # 2. Missing local-server.json during boot -> instance_marker_unavailable WITH version details.
            no_marker = rt.inspect(pub, startup_wait=0)
            self.assertEqual(no_marker["status"], "instance_marker_unavailable")
            self.assertEqual(no_marker["fork_version"], "2.29.1")
            self.assertEqual(no_marker["agy_version"], "1.5.31")

            # 3. Marker written, /health unreachable -> fork_health_unavailable WITH versions (NOT layout!).
            (state_dir / "local-server.json").write_text(json.dumps({
                "pid": 99999999,
                "host": "127.0.0.1",
                "port": 3102,
                "appRoot": str(app),
                "installMode": "npm",
            }))
            pub._get.side_effect = CloudCLIError("CloudCLI GET connection failed")
            health_down = rt.inspect(pub, startup_wait=0)
            self.assertEqual(health_down["status"], "fork_health_unavailable")
            self.assertEqual(health_down["fork_version"], "2.29.1")
            self.assertEqual(health_down["agy_version"], "1.5.31")

            # 4. Bounded startup retry: /health fails twice then succeeds on 3rd attempt.
            sleeps = []
            clock_val = [10.0]

            def fake_sleep(seconds):
                sleeps.append(seconds)
                clock_val[0] += seconds

            pub._get.side_effect = [
                CloudCLIError("CloudCLI GET connection failed"),
                CloudCLIError("CloudCLI GET returned HTTP 503", 503),
                {
                    "status": "ok",
                    "version": "2.29.1",
                    "antigravityStrictResume": 1,
                    "antigravityStrictUnrestrictedResume": 1,
                    "antigravityStructuredQuota": 1,
                },
            ]
            # Process 99999999 does not exist in /proc, so once /health passes it reaches fork_process_unavailable
            # with all three capability flags preserved.
            retried = rt.inspect(pub, startup_wait=1.0, sleep=fake_sleep, clock=lambda: clock_val[0])
            self.assertEqual(len(sleeps), 2)
            self.assertEqual(retried["status"], "fork_process_unavailable")
            self.assertTrue(retried["strict_resume"])
            self.assertTrue(retried["strict_unrestricted_resume"])
            self.assertTrue(retried["structured_quota"])

            # 4b. Upgraded v2.32.0+ personal branch builds require antigravity-turn-provenance.js
            # while rejecting unverified intermediate (<2.32.0 except 2.29.1) or major 3.x builds.
            for rejected_ver in ("2.31.0", "3.0.0"):
                (app / "package.json").write_text(json.dumps({"name": "cloudcli", "version": rejected_ver}))
                prov_file = server_dir / "modules/providers/list/antigravity/antigravity-turn-provenance.js"
                prov_file.write_text("// stub\n")
                self.assertEqual(rt.inspect(pub, startup_wait=0)["status"], "fork_or_agy_contract_unverified")

            (app / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.32.0"}))
            (server_dir / "modules/providers/list/antigravity/antigravity-turn-provenance.js").unlink()
            self.assertEqual(rt.inspect(pub, startup_wait=0)["status"], "fork_installation_unverified")

            (server_dir / "modules/providers/list/antigravity/antigravity-turn-provenance.js").write_text("// stub\n")
            pub._get.side_effect = None
            pub._get.return_value = {
                "status": "ok",
                "version": "2.32.0",
                "customBuild": True,
                "antigravityStrictResume": 1,
                "antigravityStrictUnrestrictedResume": 1,
                "antigravityStructuredQuota": 2,
            }
            upgraded = rt.inspect(pub, startup_wait=0)
            self.assertEqual(upgraded["status"], "fork_process_unavailable")
            self.assertEqual(upgraded["fork_version"], "2.32.0")
            self.assertTrue(upgraded["strict_resume"])
            self.assertTrue(upgraded["strict_unrestricted_resume"])
            self.assertEqual(upgraded["structured_quota_version"], 2)

            (app / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.33.0"}))
            pub._get.return_value = {**pub._get.return_value, "version": "2.33.0"}
            future_minor = rt.inspect(pub, startup_wait=0)
            self.assertEqual(future_minor["status"], "fork_process_unavailable")
            self.assertEqual(future_minor["fork_version"], "2.33.0")

            # Upstream v2.42.0+ renamed package.json name to @azrael/cloudcli; accept both
            # legacy "cloudcli" and scoped "@azrael/cloudcli" while rejecting unrelated names.
            (app / "package.json").write_text(json.dumps({"name": "@azrael/cloudcli", "version": "2.42.0"}))
            pub._get.return_value = {**pub._get.return_value, "version": "2.42.0"}
            scoped_pkg = rt.inspect(pub, startup_wait=0)
            self.assertEqual(scoped_pkg["status"], "fork_process_unavailable")
            self.assertEqual(scoped_pkg["fork_version"], "2.42.0")

            (app / "package.json").write_text(json.dumps({"name": "other-cli", "version": "2.42.0"}))
            self.assertEqual(rt.inspect(pub, startup_wait=0)["status"], "fork_installation_unverified")

            # Restore 2.29.1 fixture for remainder of test.
            (app / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.29.1"}))

            # 5. check_fork clearly distinguishes read-only check mode vs active resident daemon mode (`auto`)
            # and cached_state vs live_query quota source.
            now = antigravity.time.time()
            token_file = home / "fork.jwt"
            token_file.touch(mode=0o600)
            token_file.write_text("fork.jwt\n")
            live_q = quota_frame(now, five_hour=0.8, weekly=0.9)
            snap_adapter = AntigravityAdapter(Mock(_get=Mock(return_value=live_q)))
            cached_snap = snap_adapter.read_quota()
            with self.store.edit() as st:
                # Simulate transient `effective_mode="observe"` saved right after restart before quota arrived.
                st["discovery"].update(mode="auto", effective_mode="observe")
                st["snapshots"]["antigravity:unbound"] = {
                    "provider": cached_snap.provider,
                    "scope": None,
                    "observed_at": cached_snap.observed_at,
                    "status": cached_snap.status,
                    "windows": [
                        {
                            "bucket_id": w.bucket_id,
                            "window_id": w.window_id,
                            "kind": w.kind,
                            "duration_minutes": w.duration_minutes,
                            "used_percent": w.used_percent,
                            "remaining": w.remaining,
                            "resets_at": w.resets_at,
                            "applies_to": list(w.applies_to),
                            "reached_type": w.reached_type,
                        }
                        for w in cached_snap.windows
                    ],
                    "source": cached_snap.source,
                    "reason": cached_snap.reason,
                }
            verified_facts = {
                **self.facts,
                "strict_resume": True,
                "strict_unrestricted_resume": True,
                "structured_quota": True,
            }
            auth_client = Mock()
            auth_client.check.return_value = {"authenticated": True, "running": 0, "agent_status_available": False}
            auth_client._get.return_value = live_q
            cfg_disabled = replace(self.config, mode="observe", antigravity_enabled=False, antigravity_interruption_policy="structured_auto")
            cfg = replace(self.config, mode="observe", antigravity_enabled=True, antigravity_interruption_policy="structured_auto")
            with (
                self.main_store.daemon_lock(),
                patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
                patch.object(antigravity, "fork_client", side_effect=lambda _c, authenticated=False: auth_client if authenticated else Mock()),
                patch.object(antigravity.ForkRuntime, "inspect", return_value=verified_facts),
            ):
                disabled_check = antigravity.check_fork(cfg_disabled, self.store, query_quota=False)
                self.assertFalse(disabled_check["daemon_active"])
                self.assertEqual(disabled_check["effective_mode"], "observe")

                cached_check = antigravity.check_fork(cfg, self.store, query_quota=False)
                self.assertEqual(cached_check["check_mode"], "read_only")
                self.assertEqual(cached_check["configured_mode"], "observe")
                self.assertTrue(cached_check["daemon_active"])
                self.assertEqual(cached_check["daemon_mode"], "auto")
                self.assertEqual(cached_check["effective_mode"], "auto")
                self.assertEqual(cached_check["quota_source"], "cached_state")
                self.assertTrue(cached_check["structured_quota_ready"])
                self.assertEqual(cached_check["effective_interruption_policy"], "structured_auto")
                self.assertTrue(cached_check["auto_ready"])

                live_check = antigravity.check_fork(cfg, self.store, query_quota=True)
                self.assertEqual(live_check["quota_source"], "live_query")
                self.assertEqual(live_check["effective_mode"], "auto")
                self.assertTrue(live_check["auto_ready"])

            # Widening fork_generation from 8 to 11 modules on the same process does not falsely require restart.
            prev_8 = {**verified_facts, "fork_generation": [1, 2, 3, 4, 5, 6, 7, 8]}
            curr_11 = {**verified_facts, "fork_generation": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]}
            with self.store.edit() as st:
                st["fork_runtime"] = prev_8
                self.assertEqual(antigravity.record_runtime(st, curr_11, now), "verified")
                self.assertEqual(st["fork_runtime"]["fork_generation"], curr_11["fork_generation"])

    def test_full_ws_pipeline_to_scheduler_normal_and_bypass_and_negative_cases(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Thread
        from urllib.parse import urlsplit
        from websockets.sync.server import serve as ws_serve
        from cloudcli_autoresume.cloudcli import CloudCLIClient
        from cloudcli_autoresume.providers.antigravity import (
            STRUCTURED_CREDITS_ERROR_CODE,
            STRUCTURED_QUOTA_ERROR_CODE,
            resume_target,
        )

        def pb_varint(n):
            out = bytearray()
            while n >= 0x80:
                out.append((n & 0x7F) | 0x80)
                n >>= 7
            out.append(n)
            return bytes(out)

        def pb_bytes(fno, data):
            raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
            return pb_varint((fno << 3) | 2) + pb_varint(len(raw)) + raw

        def pb_bool(fno, val):
            return pb_varint((fno << 3) | 0) + pb_varint(1 if val else 0)

        def make_error_step(*, user_msg="", rpc_reason="", show_user=True, show_model=False):
            det = bytearray()
            if user_msg:
                det += pb_bytes(1, user_msg)
            if rpc_reason:
                det += pb_bytes(10, json.dumps({
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": rpc_reason,
                }))
            inner = bytearray(pb_bytes(3, det))
            if show_model:
                inner += pb_bool(4, True)
            if show_user:
                inner += pb_bool(5, True)
            return bytes(pb_bytes(24, inner))

        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "antigravity-cli"
            root.mkdir()
            project_path = str(root / "workspace")
            Path(project_path).mkdir()
            (root / "conversations").mkdir()
            native_a = "aaaaaaaa-1111-4111-8111-111111111111"
            native_b = "bbbbbbbb-2222-4222-8222-222222222222"

            with sqlite3.connect(root / "conversation_summaries.db") as con:
                con.execute(
                    "CREATE TABLE conversation_summaries("
                    "conversation_id, workspace_uris, last_user_input_step_index, not_fully_idle, killed, app_data_dir)"
                )
                con.execute(
                    "INSERT INTO conversation_summaries VALUES(?, ?, 10, 0, 0, 'antigravity-cli')",
                    (native_a, project_path),
                )
                con.execute(
                    "INSERT INTO conversation_summaries VALUES(?, ?, 20, 0, 0, 'antigravity-cli')",
                    (native_b, project_path),
                )

            def write_conv_db(nid, step, error_blob=None, extra_user_step=None):
                db_path = root / "conversations" / f"{nid}.db"
                with sqlite3.connect(db_path) as con:
                    con.execute(
                        "CREATE TABLE IF NOT EXISTS steps("
                        "idx INTEGER PRIMARY KEY, step_type INTEGER NOT NULL, status INTEGER NOT NULL, "
                        "step_payload BLOB NOT NULL, step_format INTEGER NOT NULL DEFAULT 0)"
                    )
                    con.execute("DELETE FROM steps")
                    con.execute("INSERT INTO steps VALUES(?, 14, 3, ?, 0)", (step, b"\x08\x0e"))
                    if error_blob is not None:
                        con.execute("INSERT INTO steps VALUES(?, 17, 5, ?, 0)", (step + 1, error_blob))
                    if extra_user_step is not None:
                        con.execute("INSERT INTO steps VALUES(?, 14, 3, ?, 0)", (extra_user_step, b"\x08\x0e"))

            for nid, step in ((native_a, 10), (native_b, 20)):
                log_dir = root / "brain" / nid / ".system_generated/logs"
                log_dir.mkdir(parents=True)
                (log_dir / "transcript.jsonl").write_text(
                    json.dumps({"type": "USER_INPUT", "step_index": step, "content": "task"}) + "\n"
                    + json.dumps({"type": "PLANNER_RESPONSE", "step_index": step + 1, "model": "gemini-4-neon-high"}) + "\n"
                )

            now = [float(int(antigravity.time.time()) - 1)]
            server_state = {
                "running": [],
                "recent_terminal": [],
                "quota": quota_frame(now[0], five_hour=0.0, weekly=0.5),
                "sessions": {
                    "app-normal": {
                        "native_id": native_a,
                        "mode": "acceptEdits",
                        "provenance": {
                            "sessionId": "app-normal",
                            "nativeId": native_a,
                            "projectPath": project_path,
                            "nativeStep": 10,
                            "nativeModel": "gemini-4-neon-high",
                            "permissionMode": "acceptEdits",
                            "skipPermissions": False,
                            "unrestrictedRevoked": False,
                        },
                    },
                    "app-bypass": {
                        "native_id": native_b,
                        "mode": "bypassPermissions",
                        "provenance": {
                            "sessionId": "app-bypass",
                            "nativeId": native_b,
                            "projectPath": project_path,
                            "nativeStep": 20,
                            "nativeModel": "gemini-4-neon-high",
                            "permissionMode": "bypassPermissions",
                            "skipPermissions": True,
                            "unrestrictedRevoked": False,
                        },
                    },
                },
                "ws_replays": {},
                "strict_sends": [],
                "running_delay_polls": 0,
            }

            ws_server = ws_serve(
                lambda sock: _ws_handler(sock),
                "127.0.0.1",
                0,
            )
            ws_port = ws_server.socket.getsockname()[1]

            def _ws_handler(sock):
                try:
                    for raw in sock:
                        msg = json.loads(raw)
                        if msg.get("type") == "chat.subscribe":
                            for target in msg.get("sessions", []):
                                sid = target["sessionId"]
                                script = server_state["ws_replays"].get(sid)
                                if script:
                                    for frame in script(target):
                                        sock.send(json.dumps(frame))
                        elif msg.get("type") == "chat.send" and "strictAntigravityResume" in msg:
                            server_state["strict_sends"].append(msg)
                            strict_req = msg["strictAntigravityResume"]
                            sock.send(json.dumps({
                                "kind": "strict_resume_accepted",
                                "sessionId": msg["sessionId"],
                                "requestId": strict_req["requestId"],
                                "nativeId": strict_req["nativeId"],
                                "runId": f"resumed-{msg['sessionId']}",
                            }))
                except Exception:
                    return

            ws_thread = Thread(target=ws_server.serve_forever, daemon=True)
            ws_thread.start()
            self.addCleanup(ws_server.shutdown)

            class ForkHandler(BaseHTTPRequestHandler):
                def log_message(self, *_args):
                    return

                def _json(self, payload, code=200):
                    body = json.dumps(payload).encode("utf-8")
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def do_GET(self):
                    parsed = urlsplit(self.path)
                    p = parsed.path
                    if p == "/health":
                        self._json({
                            "status": "ok",
                            "version": "2.29.1",
                            "antigravityStrictResume": 1,
                            "antigravityStrictUnrestrictedResume": 1,
                            "antigravityStructuredQuota": 1,
                        })
                    elif p == "/api/auth/user":
                        self._json({"user": {"id": 1}})
                    elif p == "/api/projects":
                        self._json([{
                            "projectId": "proj-1",
                            "path": project_path,
                            "sessions": [
                                {"id": sid, "provider": "antigravity"}
                                for sid in server_state["sessions"]
                            ],
                            "sessionMeta": {"hasMore": False, "total": len(server_state["sessions"])},
                        }])
                    elif p == "/api/providers/sessions/running":
                        if server_state["running_delay_polls"] > 0:
                            server_state["running_delay_polls"] -= 1
                            with sqlite3.connect(root / "conversation_summaries.db") as c:
                                c.execute("UPDATE conversation_summaries SET not_fully_idle = 1 WHERE conversation_id = ?", (native_a,))
                            self._json({
                                "success": True,
                                "data": {
                                    "sessions": [{
                                        "sessionId": "app-normal",
                                        "runId": "run-normal-1",
                                        "provider": "antigravity",
                                        "startedAt": int(now[0] * 1000) - 500,
                                        "lastSeq": 1,
                                    }],
                                    "recentTerminal": [],
                                },
                            })
                        else:
                            with sqlite3.connect(root / "conversation_summaries.db") as c:
                                c.execute("UPDATE conversation_summaries SET not_fully_idle = 0")
                            self._json({
                                "success": True,
                                "data": {
                                    "sessions": list(server_state["running"]),
                                    "recentTerminal": list(server_state["recent_terminal"]),
                                },
                            })
                    elif p.startswith("/api/providers/sessions/") and p.endswith("/provider-id"):
                        sid = p.split("/")[4]
                        self._json({"success": True, "data": {"sessionId": server_state["sessions"][sid]["native_id"]}})
                    elif p.startswith("/api/providers/sessions/"):
                        sid = p.split("/")[4]
                        self._json({
                            "success": True,
                            "data": {
                                "sessionId": sid,
                                "provider": "antigravity",
                                "summary": sid,
                                "isArchived": False,
                                "project": {
                                    "projectId": "proj-1",
                                    "path": project_path,
                                    "fullPath": project_path,
                                    "displayName": "proj-1",
                                    "isArchived": False,
                                },
                            },
                        })
                    elif p.startswith("/api/providers/antigravity/sessions/") and p.endswith("/active-model"):
                        sid = p.split("/")[5]
                        info = server_state["sessions"][sid]
                        self._json({
                            "success": True,
                            "data": {
                                "sessionId": sid,
                                "provider": "antigravity",
                                "source": "session",
                                "model": "gemini-4-neon",
                                "effort": "high",
                                "permissionMode": info["mode"],
                                "lastTurnProvenance": info["provenance"],
                                "recentTurnProvenance": [info["provenance"]],
                            },
                        })
                    elif p == "/api/providers/antigravity/models":
                        self._json({"success": True, "data": model_catalog()})
                    elif p == "/api/providers/quota":
                        self._json(server_state["quota"])
                    else:
                        self._json({"error": p}, code=404)

            http_server = ThreadingHTTPServer(("127.0.0.1", 0), ForkHandler)
            http_port = http_server.server_address[1]
            Thread(target=http_server.serve_forever, daemon=True).start()
            self.addCleanup(http_server.server_close)
            self.addCleanup(http_server.shutdown)

            client = CloudCLIClient(f"http://127.0.0.1:{http_port}", token="eyJhbGciOiJIUzI1NiJ9.eyJ1c2VySWQiOjF9.sig", antigravity_fork=True)
            client._ws_url = f"ws://127.0.0.1:{ws_port}/ws"
            self.addCleanup(client.close)

            facts = {
                **self.facts,
                "strict_resume": True,
                "strict_unrestricted_resume": True,
                "structured_quota": True,
            }
            runtime = SimpleNamespace(native_root=root, inspect=Mock(return_value=facts))
            adapter = AntigravityAdapter(client, clock=lambda: now[0], interruption_policy="structured_auto")
            cfg = Config(antigravity_interruption_policy="structured_auto", notification_delay=0, launch_interval=1)
            store = StateStore(root / "state")
            sched = Scheduler(
                store,
                cfg,
                {"antigravity": adapter},
                lambda aid: resume_target(client, runtime, aid),
                clock=lambda: now[0],
                manual_review=lambda _: True,
            )
            sched.start_auto()

            # Baseline poll.
            b0 = client.poll({})
            cursors = b0.cursors
            base_ms = cursors["baseline_ms"]

            # 1. Live WS turn on `app-normal` (`acceptEdits`) fails with QUOTA_EXHAUSTED, and idle state
            # settles one poll later inside `_annotate`'s bounded settle loop!
            write_conv_db(
                native_a,
                10,
                make_error_step(
                    user_msg="You have exhausted your quota on this model.",
                    rpc_reason="QUOTA_EXHAUSTED",
                ),
            )
            server_state["running"] = [{
                "sessionId": "app-normal",
                "runId": "run-normal-1",
                "provider": "antigravity",
                "startedAt": base_ms + 100,
                "lastSeq": 1,
            }]
            server_state["ws_replays"]["app-normal"] = lambda _t: [
                {
                    "kind": "chat_subscribed",
                    "sessionId": "app-normal",
                    "isProcessing": True,
                    "lastSeq": 1,
                    "replayAfterSeq": 0,
                    "streamEpoch": "ep-1",
                    "activeRunId": "run-normal-1",
                    "stale": False,
                    "replayCompleteForCurrentRun": True,
                    "pendingPermissions": [],
                    "backgroundTasks": [],
                    "backgroundWorkPending": False,
                },
                {
                    "kind": "complete",
                    "provider": "antigravity",
                    "sessionId": "app-normal",
                    "actualSessionId": "app-normal",
                    "seq": 1,
                    "streamEpoch": "ep-1",
                    "exitCode": 1,
                    "success": False,
                    "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE,
                    "terminalNativeStep": 10,
                },
            ]
            b1 = client.poll(cursors)
            cursors = b1.cursors
            server_state["running"] = []
            # Simulate complete arriving 100ms before `/sessions/running` and `not_fully_idle` settle!
            server_state["running_delay_polls"] = 1
            annotated1 = antigravity._annotate(
                b1, runtime, client=client, adapter=adapter, facts=facts,
                policy="structured_auto", settle_timeout=1.0, settle_interval=0.02,
            )
            sched.record_observations(annotated1)
            tasks = list(store.read()["tasks"].values())
            self.assertEqual(len(tasks), 1)
            normal_tid = tasks[0]["task_id"]
            self.assertEqual(tasks[0]["status"], "waiting_quota")
            self.assertEqual(tasks[0]["session"]["permission_mode"], "acceptEdits")

            # 2. Sub-poll-interval fast `bypassPermissions` failure via `recentTerminal` + `expectedRunId` WS replay,
            # even when adapter.snapshot had a pre-failure cached reading (<100%) from 10s earlier!
            pre_failure_quota = quota_frame(now[0] - 10, five_hour=0.5, weekly=0.5)
            server_state["quota"] = pre_failure_quota
            adapter.snapshot = adapter.read_quota()
            now[0] += 10
            server_state["quota"] = quota_frame(now[0], five_hour=0.0, weekly=0.5)
            write_conv_db(
                native_b,
                20,
                make_error_step(
                    user_msg="You have exhausted your quota on this model.",
                    rpc_reason="QUOTA_EXHAUSTED",
                ),
            )
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass",
                "runId": "run-bypass-fast",
                "provider": "antigravity",
                "startedAt": base_ms + 500,
                "completedAt": base_ms + 650,
                "lastSeq": 1300,
            }]
            stream_deltas = [
                {
                    "kind": "stream_delta",
                    "provider": "antigravity",
                    "sessionId": "app-bypass",
                    "seq": seq_idx,
                    "streamEpoch": "ep-1",
                    "content": "x",
                }
                for seq_idx in range(1, 1300)
            ]
            server_state["ws_replays"]["app-bypass"] = lambda target: (
                [
                    {
                        "kind": "chat_subscribed",
                        "sessionId": "app-bypass",
                        "isProcessing": False,
                        "lastSeq": 1300,
                        "replayAfterSeq": 0,
                        "streamEpoch": "ep-1",
                        "activeRunId": target.get("expectedRunId"),
                        "stale": False,
                        "replayCompleteForCurrentRun": True,
                        "pendingPermissions": [],
                        "backgroundTasks": [],
                        "backgroundWorkPending": False,
                    },
                    *stream_deltas,
                    {
                        "kind": "complete",
                        "provider": "antigravity",
                        "sessionId": "app-bypass",
                        "actualSessionId": "app-bypass",
                        "seq": 1300,
                        "streamEpoch": "ep-1",
                        "exitCode": 1,
                        "success": False,
                        "aborted": False,
                        "terminalCode": STRUCTURED_QUOTA_ERROR_CODE,
                        "terminalNativeStep": 20,
                    },
                ]
                if target.get("expectedRunId") == "run-bypass-fast"
                else []
            )
            b2 = client.poll(cursors)
            cursors = b2.cursors
            annotated2 = antigravity._annotate(
                b2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto",
            )
            sched.record_observations(annotated2)
            for _ in range(4):
                if "app-bypass" not in cursors.get("runs", {}):
                    break
                b2_more = client.poll(cursors)
                cursors = b2_more.cursors
                sched.record_observations(
                    antigravity._annotate(
                        b2_more, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto",
                    )
                )
            by_app = {t["session"]["app_id"]: t for t in store.read()["tasks"].values()}
            self.assertEqual(by_app["app-bypass"]["status"], "waiting_quota")
            self.assertEqual(by_app["app-bypass"]["session"]["permission_mode"], "bypassPermissions")
            # Fresh post-failure quota snapshot prevented premature ready transition!
            sched.tick()
            self.assertEqual(store.read()["tasks"][by_app["app-bypass"]["task_id"]]["status"], "waiting_quota")

            # Duplicate poll with same `recentTerminal` entry is deduplicated by `terminal_runs` cursor!
            b2_dup = client.poll(cursors)
            cursors = b2_dup.cursors
            self.assertEqual(b2_dup.events, [])
            server_state["recent_terminal"] = []

            #Quota recovers -> both normal (`acceptEdits`) and unrestricted (`bypassPermissions`) tasks resume & confirm!
            now[0] += 65
            server_state["quota"] = quota_frame(now[0], five_hour=1.0, weekly=0.5)
            adapter.snapshot = adapter.read_quota()
            sched.tick()
            self.assertEqual(store.read()["tasks"][normal_tid]["status"], "ready")
            self.assertEqual(store.read()["tasks"][by_app["app-bypass"]["task_id"]]["status"], "ready")

            req1 = sched.dispatch_next(
                lambda _: True,
                lambda orig, text: send_resume(client, runtime, None, facts, orig, text, 2),
            )
            now[0] += 2
            server_state["quota"] = quota_frame(now[0], five_hour=0.95, weekly=0.5)
            adapter.snapshot = adapter.read_quota()
            sched.tick()
            req2 = sched.dispatch_next(
                lambda _: True,
                lambda orig, text: send_resume(client, runtime, None, facts, orig, text, 2),
            )
            self.assertIsNotNone(req1)
            self.assertIsNotNone(req2)
            self.assertEqual(len(server_state["strict_sends"]), 2)
            sent_modes = {m["sessionId"]: m["options"]["permissionMode"] for m in server_state["strict_sends"]}
            self.assertEqual(sent_modes, {"app-normal": "acceptEdits", "app-bypass": "bypassPermissions"})

            # Confirm both successor turns in transcripts & provenance.
            for sid, nid, old_step, new_step in (
                ("app-normal", native_a, 10, 12),
                ("app-bypass", native_b, 20, 22),
            ):
                sent_msg = next(m["content"] for m in server_state["strict_sends"] if m["sessionId"] == sid)
                tfile = root / "brain" / nid / ".system_generated/logs/transcript.jsonl"
                tfile.write_text(
                    json.dumps({"type": "USER_INPUT", "step_index": old_step, "content": "task"}) + "\n"
                    + json.dumps({
                        "type": "USER_INPUT",
                        "step_index": new_step,
                        "content": sent_msg,
                        "created_at": datetime.fromtimestamp(now[0], UTC).isoformat(),
                    }) + "\n"
                    + json.dumps({"type": "PLANNER_RESPONSE", "step_index": new_step + 1, "model": "gemini-4-neon-high"}) + "\n"
                )
                with sqlite3.connect(root / "conversation_summaries.db") as con:
                    con.execute("UPDATE conversation_summaries SET last_user_input_step_index = ? WHERE conversation_id = ?", (new_step, nid))
                server_state["sessions"][sid]["provenance"] = {
                    **server_state["sessions"][sid]["provenance"],
                    "nativeStep": new_step,
                }
            sched.confirm_dispatches(lambda *args: confirm_resume(client, runtime, *args))
            self.assertEqual(store.read()["tasks"][normal_tid]["status"], "resumed")
            self.assertEqual(store.read()["tasks"][by_app["app-bypass"]["task_id"]]["status"], "resumed")

            # 3. Negative cases over real WS replay:
            # (a) Ordinary / transient 429 error (`RATE_LIMIT_EXCEEDED`), (b) Cancelled run, (c) Seq gap (dropped frame),
            # (d) Late old-step failure (`step=10` arriving when session is already at `step=12`),
            # (e) Paid credits exhausted (`INSUFFICIENT_G1_CREDITS_BALANCE` -> needs_attention, NOT waiting_quota).
            def replay_case(run_id, frames):
                now[0] += 5
                server_state["recent_terminal"] = [{
                    "sessionId": "app-normal",
                    "runId": run_id,
                    "provider": "antigravity",
                    "startedAt": int(now[0] * 1000) - 200,
                    "completedAt": int(now[0] * 1000) - 50,
                    "lastSeq": frames[-1]["seq"],
                }]
                server_state["ws_replays"]["app-normal"] = lambda target: [
                    {
                        "kind": "chat_subscribed",
                        "sessionId": "app-normal",
                        "isProcessing": False,
                        "lastSeq": frames[-1]["seq"],
                        "replayAfterSeq": 0,
                        "streamEpoch": "ep-1",
                        "activeRunId": target.get("expectedRunId"),
                        "stale": False,
                        "replayCompleteForCurrentRun": True,
                        "pendingPermissions": [],
                        "backgroundTasks": [],
                        "backgroundWorkPending": False,
                    },
                    *frames,
                ]
                nonlocal cursors
                batch = client.poll(cursors)
                cursors = batch.cursors
                server_state["recent_terminal"] = []
                sched.record_observations(
                    antigravity._annotate(
                        batch, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto",
                    )
                )

            # (a) Ordinary transient 429 (`RATE_LIMIT_EXCEEDED`) without terminalCode -> not queued, no needs_attention.
            write_conv_db(native_a, 12, make_error_step(user_msg="Our servers are experiencing high traffic right now, please try again in a minute.", rpc_reason="RATE_LIMIT_EXCEEDED"))
            replay_case("run-neg-ordinary", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                "exitCode": 1, "success": False, "aborted": False,
            }])
            self.assertFalse(any(t["status"] in {"waiting_quota", "needs_attention"} for t in store.read()["tasks"].values()))

            # (b) Cancelled run -> no waiting_quota or needs_attention.
            replay_case("run-neg-cancel", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                "exitCode": 0, "success": False, "aborted": True,
            }])
            self.assertFalse(any(t["status"] in {"waiting_quota", "needs_attention"} for t in store.read()["tasks"].values()))

            # (c) Dropped frame (`seq=2` after `replayAfterSeq=0`) -> coverage gap strips terminalCode, never queues.
            write_conv_db(native_a, 12, make_error_step(user_msg="You have exhausted your quota on this model.", rpc_reason="QUOTA_EXHAUSTED"))
            replay_case("run-neg-gap", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 2, "streamEpoch": "ep-1",
                "exitCode": 1, "success": False, "aborted": False,
                "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 12,
            }])
            self.assertFalse(any(t["status"] in {"waiting_quota", "needs_attention"} for t in store.read()["tasks"].values()))

            # (d) Late old-turn event (`terminalNativeStep=10` while current head is `step=12`) -> superseded, never attached to step 12!
            replay_case("run-neg-late-old", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                "exitCode": 1, "success": False, "aborted": False,
                "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 10,
            }])
            self.assertFalse(any(t["status"] in {"waiting_quota", "needs_attention"} for t in store.read()["tasks"].values()))

            # (e) Paid AI credits exhausted (`INSUFFICIENT_G1_CREDITS_BALANCE`) -> routes to `needs_attention` (`antigravity_credits_exhausted`), NOT `waiting_quota`!
            write_conv_db(native_a, 12, make_error_step(user_msg="Your AI credits balance is too low to continue.", rpc_reason="INSUFFICIENT_G1_CREDITS_BALANCE"))
            replay_case("run-neg-credits", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                "exitCode": 1, "success": False, "aborted": False,
                "terminalCode": STRUCTURED_CREDITS_ERROR_CODE, "terminalNativeStep": 12,
            }])
            credits_tasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-neg-credits"]
            self.assertEqual(len(credits_tasks), 1)
            self.assertEqual(credits_tasks[0]["status"], "needs_attention")
            self.assertEqual(credits_tasks[0]["reason"], STRUCTURED_CREDITS_ERROR_CODE)
            self.assertFalse(credits_tasks[0]["interruption"]["resumable"])

            # (f) QUOTA_EXHAUSTED on a new turn (`step=14`) when `/usage` still reports `< 100%`
            # (`five_hour=0.25, weekly=0.5`) stops in `needs_attention` (`antigravity_quota_window_not_exhausted`)
            # instead of entering an auto-resume loop!
            server_state["quota"] = quota_frame(now[0] + 5, five_hour=0.25, weekly=0.5)
            tfile_a = root / "brain" / native_a / ".system_generated/logs/transcript.jsonl"
            tfile_a.write_text(
                tfile_a.read_text()
                + json.dumps({"type": "USER_INPUT", "step_index": 14, "content": "follow-up"}) + "\n"
            )
            with sqlite3.connect(root / "conversation_summaries.db") as con:
                con.execute(
                    "UPDATE conversation_summaries SET last_user_input_step_index = 14 WHERE conversation_id = ?",
                    (native_a,),
                )
            server_state["sessions"]["app-normal"]["provenance"] = {
                **server_state["sessions"]["app-normal"]["provenance"],
                "nativeStep": 14,
            }
            write_conv_db(native_a, 14, make_error_step(user_msg="You have exhausted your quota on this model.", rpc_reason="QUOTA_EXHAUSTED"))
            replay_case("run-neg-submodel-quota", [{
                "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                "exitCode": 1, "success": False, "aborted": False,
                "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 14,
            }])
            submodel_tasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-neg-submodel-quota"]
            self.assertEqual(len(submodel_tasks), 1)
            self.assertEqual(submodel_tasks[0]["status"], "needs_attention")
            self.assertEqual(submodel_tasks[0]["reason"], "antigravity_quota_window_not_exhausted")

            # (g) Brand-new step-0 session failing before `transcript.jsonl` exists still recovers `native_user_step=0`
            # from `conversations/<id>.db`!
            native_c = "cccccccc-3333-4333-8333-333333333333"
            with sqlite3.connect(root / "conversation_summaries.db") as con:
                con.execute(
                    "INSERT INTO conversation_summaries VALUES(?, ?, -1, 0, 0, 'antigravity-cli')",
                    (native_c, project_path),
                )
            write_conv_db(native_c, 0, make_error_step(user_msg="You have exhausted your quota on this model.", rpc_reason="QUOTA_EXHAUSTED"))
            step0_check = inspect_native(
                root,
                Session("app-step0", "antigravity", "proj-1", "proj-1", project_path, "app-step0", provider_id=native_c),
            )
            self.assertEqual(step0_check["mapping"], "matched")
            self.assertEqual(step0_check["native_user_step"], 0)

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

    def test_short_turn_ws_replay_delayed_frames_reconnect_multirun_and_strict_error_classification(self):
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        from threading import Event, Thread
        from urllib.parse import urlsplit
        from websockets.sync.server import serve as ws_serve

        from cloudcli_autoresume.cloudcli import CloudCLIClient
        from cloudcli_autoresume.providers.antigravity import (
            STRUCTURED_CREDITS_ERROR_CODE,
            STRUCTURED_QUOTA_ERROR_CODE,
            _classify_cortex_error_details,
            classify_native_turn_error,
            resume_target,
        )

        def pb_varint(n):
            out = bytearray()
            while n >= 0x80:
                out.append((n & 0x7F) | 0x80)
                n >>= 7
            out.append(n)
            return bytes(out)

        def pb_bytes(fno, data):
            raw = data.encode("utf-8") if isinstance(data, str) else bytes(data)
            return pb_varint((fno << 3) | 2) + pb_varint(len(raw)) + raw

        def pb_uint(fno, val):
            return pb_varint((fno << 3) | 0) + pb_varint(int(val))

        def make_details(*, user_msg="", details="", rpc_reasons=(), extra_raw_rpc=(), http_code=0, benign=False):
            det = bytearray()
            if user_msg:
                det += pb_bytes(1, user_msg)
            if benign:
                det += pb_uint(4, 1)
            if details:
                det += pb_bytes(5, details)
            if http_code:
                det += pb_uint(7, http_code)
            for reason in rpc_reasons:
                det += pb_bytes(10, json.dumps({
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": reason,
                }))
            for raw in extra_raw_rpc:
                det += pb_bytes(10, raw)
            return bytes(det)

        def wrap_error_step(details_blob, *, show_user=True, show_model=False):
            inner = bytearray(pb_bytes(3, details_blob))
            if show_model:
                inner += pb_uint(4, 1)
            if show_user:
                inner += pb_uint(5, 1)
            return bytes(pb_bytes(24, inner))

        # --- Part A: Direct classifier verification (no text fallback, order-independent conflict rejection) ---
        self.assertEqual(
            _classify_cortex_error_details(make_details(user_msg="You have exhausted your quota on this model.")),
            "machine_code_missing",
        )
        self.assertEqual(
            _classify_cortex_error_details(make_details(user_msg="Your AI credits balance is too low to continue.")),
            "machine_code_missing",
        )
        self.assertEqual(
            _classify_cortex_error_details(make_details(
                user_msg="You have exhausted your quota on this model.",
                rpc_reasons=("QUOTA_EXHAUSTED", "QUOTA_EXHAUSTED"),
                details="RESOURCE_EXHAUSTED",
                http_code=429,
                extra_raw_rpc=(json.dumps({"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "60s"}),),
            )),
            STRUCTURED_QUOTA_ERROR_CODE,
        )
        self.assertEqual(
            _classify_cortex_error_details(make_details(
                rpc_reasons=("INSUFFICIENT_G1_CREDITS_BALANCE", "PREPAID_BALANCE_EXHAUSTED"),
            )),
            STRUCTURED_CREDITS_ERROR_CODE,
        )
        for pair in (
            ("QUOTA_EXHAUSTED", "RATE_LIMIT_EXCEEDED"),
            ("RATE_LIMIT_EXCEEDED", "QUOTA_EXHAUSTED"),
            ("QUOTA_EXHAUSTED", "INSUFFICIENT_G1_CREDITS_BALANCE"),
            ("INSUFFICIENT_G1_CREDITS_BALANCE", "QUOTA_EXHAUSTED"),
            ("QUOTA_EXHAUSTED", "MODEL_CAPACITY_EXHAUSTED"),
            ("MODEL_CAPACITY_EXHAUSTED", "QUOTA_EXHAUSTED"),
        ):
            self.assertEqual(
                _classify_cortex_error_details(make_details(
                    user_msg="You have exhausted your quota on this model.",
                    rpc_reasons=pair,
                )),
                "conflicting_error_codes",
                msg=f"Order-dependent classification on {pair}",
            )
        self.assertEqual(
            _classify_cortex_error_details(make_details(
                rpc_reasons=("QUOTA_EXHAUSTED",),
                details="RATE_LIMIT_EXCEEDED",
            )),
            "conflicting_error_codes",
        )
        self.assertEqual(
            _classify_cortex_error_details(make_details(
                rpc_reasons=("QUOTA_EXHAUSTED",),
                extra_raw_rpc=("not-valid-json",),
            )),
            "conflicting_error_codes",
        )

        # --- Part B: Full HTTP + WS + Native SQLite + Scheduler pipeline for Round 3 counterexamples ---
        with TemporaryDirectory() as tmp:
            root = Path(tmp) / "antigravity-cli"
            root.mkdir()
            project_path = str(root / "workspace")
            Path(project_path).mkdir()
            (root / "conversations").mkdir()
            native_norm = "11111111-aaaa-4111-8111-111111111111"
            native_byp = "22222222-bbbb-4222-8222-222222222222"

            with sqlite3.connect(root / "conversation_summaries.db") as con:
                con.execute(
                    "CREATE TABLE conversation_summaries("
                    "conversation_id, workspace_uris, last_user_input_step_index, not_fully_idle, killed, app_data_dir)"
                )
                con.execute(
                    "INSERT INTO conversation_summaries VALUES(?, ?, 10, 0, 0, 'antigravity-cli')",
                    (native_norm, project_path),
                )
                con.execute(
                    "INSERT INTO conversation_summaries VALUES(?, ?, 20, 0, 0, 'antigravity-cli')",
                    (native_byp, project_path),
                )

            def set_session_step(sid, nid, step, error_blobs=()):
                log_dir = root / "brain" / nid / ".system_generated/logs"
                log_dir.mkdir(parents=True, exist_ok=True)
                (log_dir / "transcript.jsonl").write_text(
                    json.dumps({"type": "USER_INPUT", "step_index": step, "content": "task"}) + "\n"
                    + json.dumps({"type": "PLANNER_RESPONSE", "step_index": step + 1, "model": "gemini-4-neon-high"}) + "\n"
                )
                with sqlite3.connect(root / "conversation_summaries.db") as con:
                    con.execute(
                        "UPDATE conversation_summaries SET last_user_input_step_index = ? WHERE conversation_id = ?",
                        (step, nid),
                    )
                db_path = root / "conversations" / f"{nid}.db"
                with sqlite3.connect(db_path) as con:
                    con.execute(
                        "CREATE TABLE IF NOT EXISTS steps("
                        "idx INTEGER PRIMARY KEY, step_type INTEGER NOT NULL, status INTEGER NOT NULL, "
                        "step_payload BLOB NOT NULL, step_format INTEGER NOT NULL DEFAULT 0)"
                    )
                    con.execute("DELETE FROM steps")
                    con.execute("INSERT INTO steps VALUES(?, 14, 3, ?, 0)", (step, b"\x08\x0e"))
                    for offset, blob in enumerate(error_blobs, start=1):
                        con.execute("INSERT INTO steps VALUES(?, 17, 5, ?, 0)", (step + offset, blob))
                server_state["sessions"][sid]["provenance"] = {
                    **server_state["sessions"][sid]["provenance"],
                    "nativeStep": step,
                }

            now = [float(int(antigravity.time.time()) - 1)]
            server_state = {
                "running": [],
                "recent_terminal": [],
                "quota": quota_frame(now[0], five_hour=0.0, weekly=0.5),
                "subscriptions": [],
                "ws_handlers": {},
                "sessions": {
                    "app-normal": {
                        "native_id": native_norm,
                        "mode": "acceptEdits",
                        "provenance": {
                            "sessionId": "app-normal",
                            "nativeId": native_norm,
                            "projectPath": project_path,
                            "nativeStep": 10,
                            "nativeModel": "gemini-4-neon-high",
                            "permissionMode": "acceptEdits",
                            "skipPermissions": False,
                            "unrestrictedRevoked": False,
                        },
                    },
                    "app-bypass": {
                        "native_id": native_byp,
                        "mode": "bypassPermissions",
                        "provenance": {
                            "sessionId": "app-bypass",
                            "nativeId": native_byp,
                            "projectPath": project_path,
                            "nativeStep": 20,
                            "nativeModel": "gemini-4-neon-high",
                            "permissionMode": "bypassPermissions",
                            "skipPermissions": True,
                            "unrestrictedRevoked": False,
                        },
                    },
                },
            }

            quota_blob = wrap_error_step(make_details(
                user_msg="You have exhausted your quota on this model.",
                rpc_reasons=("QUOTA_EXHAUSTED",),
            ))
            rate_blob = wrap_error_step(make_details(
                user_msg="Too many requests",
                rpc_reasons=("RATE_LIMIT_EXCEEDED",),
            ))
            set_session_step("app-normal", native_norm, 10, (quota_blob, rate_blob))
            self.assertEqual(classify_native_turn_error(root, native_norm, 10), "conflicting_error_codes")
            set_session_step("app-normal", native_norm, 10, (rate_blob, quota_blob))
            self.assertEqual(classify_native_turn_error(root, native_norm, 10), "conflicting_error_codes")

            set_session_step("app-normal", native_norm, 10, (quota_blob,))
            set_session_step("app-bypass", native_byp, 20, (quota_blob,))

            def _ws_handler(sock):
                try:
                    for raw in sock:
                        msg = json.loads(raw)
                        if msg.get("type") == "chat.subscribe":
                            for target in list(msg.get("sessions", [])):
                                sid = target["sessionId"]
                                server_state["subscriptions"].append(dict(target))
                                fn = server_state["ws_handlers"].get(sid)
                                if fn:
                                    fn(sock, target)
                except Exception:
                    return

            ws_server = ws_serve(_ws_handler, "127.0.0.1", 0)
            ws_port = ws_server.socket.getsockname()[1]
            Thread(target=ws_server.serve_forever, daemon=True).start()
            self.addCleanup(ws_server.shutdown)

            class ForkHandler(BaseHTTPRequestHandler):
                def log_message(self, *_args):
                    return

                def _json(self, payload, code=200):
                    body = json.dumps(payload).encode("utf-8")
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def do_GET(self):
                    p = urlsplit(self.path).path
                    if p == "/health":
                        self._json({
                            "status": "ok",
                            "version": "2.29.1",
                            "antigravityStrictResume": 1,
                            "antigravityStrictUnrestrictedResume": 1,
                            "antigravityStructuredQuota": 2,
                        })
                    elif p == "/api/auth/user":
                        self._json({"user": {"id": 1}})
                    elif p == "/api/projects":
                        self._json([{
                            "projectId": "proj-1",
                            "path": project_path,
                            "fullPath": project_path,
                            "displayName": "proj-1",
                            "isArchived": False,
                            "sessions": [
                                {"id": "app-normal", "provider": "antigravity"},
                                {"id": "app-bypass", "provider": "antigravity"},
                            ],
                            "sessionMeta": {"hasMore": False, "total": 2},
                        }])
                    elif p == "/api/providers/sessions/running":
                        self._json({
                            "success": True,
                            "data": {
                                "sessions": server_state["running"],
                                "recentTerminal": server_state["recent_terminal"],
                            },
                        })
                    elif p.startswith("/api/providers/sessions/") and p.endswith("/provider-id"):
                        sid = p.split("/")[4]
                        self._json({"success": True, "data": {"sessionId": server_state["sessions"][sid]["native_id"]}})
                    elif p.startswith("/api/providers/sessions/"):
                        sid = p.split("/")[4]
                        self._json({
                            "success": True,
                            "data": {
                                "sessionId": sid,
                                "provider": "antigravity",
                                "summary": sid,
                                "isArchived": False,
                                "project": {
                                    "projectId": "proj-1",
                                    "path": project_path,
                                    "fullPath": project_path,
                                    "displayName": "proj-1",
                                    "isArchived": False,
                                },
                            },
                        })
                    elif p.startswith("/api/providers/antigravity/sessions/") and p.endswith("/active-model"):
                        sid = p.split("/")[5]
                        info = server_state["sessions"][sid]
                        self._json({
                            "success": True,
                            "data": {
                                "sessionId": sid,
                                "provider": "antigravity",
                                "source": "session",
                                "model": "gemini-4-neon",
                                "effort": "high",
                                "permissionMode": info["mode"],
                                "lastTurnProvenance": info["provenance"],
                                "recentTurnProvenance": [info["provenance"]],
                            },
                        })
                    elif p == "/api/providers/antigravity/models":
                        self._json({"success": True, "data": model_catalog()})
                    elif p == "/api/providers/quota":
                        self._json(server_state["quota"])
                    else:
                        self._json({"error": p}, code=404)

            http_server = ThreadingHTTPServer(("127.0.0.1", 0), ForkHandler)
            http_port = http_server.server_address[1]
            Thread(target=http_server.serve_forever, daemon=True).start()
            self.addCleanup(http_server.server_close)
            self.addCleanup(http_server.shutdown)

            jwt_token = "eyJhbGciOiJIUzI1NiJ9.eyJ1c2VySWQiOjF9.sig"

            def make_client():
                c = CloudCLIClient(f"http://127.0.0.1:{http_port}", token=jwt_token, timeout=2, antigravity_fork=True)
                c._ws_url = f"ws://127.0.0.1:{ws_port}/ws"
                self.addCleanup(c.close)
                return c

            client = make_client()
            facts = {
                **self.facts,
                "strict_resume": True,
                "strict_unrestricted_resume": True,
                "structured_quota": True,
                "structured_quota_version": 2,
            }
            runtime = SimpleNamespace(native_root=root, inspect=Mock(return_value=facts))
            adapter = AntigravityAdapter(client, clock=lambda: now[0], interruption_policy="structured_auto")
            cfg = Config(antigravity_interruption_policy="structured_auto", notification_delay=0, launch_interval=1)
            store = StateStore(root / "state")
            sched = Scheduler(
                store,
                cfg,
                {"antigravity": adapter},
                lambda aid: resume_target(client, runtime, aid),
                clock=lambda: now[0],
                manual_review=lambda _: True,
            )
            sched.start_auto()

            b0 = client.poll({})
            cursors = b0.cursors
            base_ms = cursors["baseline_ms"]

            def ack_frame(sid, run_id, last_seq, *, after_seq=None):
                frame = {
                    "kind": "chat_subscribed",
                    "sessionId": sid,
                    "isProcessing": False,
                    "lastSeq": last_seq,
                    "streamEpoch": "ep-1",
                    "activeRunId": run_id,
                    "stale": False,
                    "replayCompleteForCurrentRun": True,
                    "pendingPermissions": [],
                    "backgroundTasks": [],
                    "backgroundWorkPending": False,
                }
                if after_seq is not None:
                    frame["replayAfterSeq"] = after_seq
                return frame

            # 1. Multi-session concurrent poll + Exact 1300-frame delayed terminal frame (0.30s > 0.15s _WS_WINDOW):
            # `app-normal` completes immediately in Poll 1, while `app-bypass` sends seq 1..1299 in Poll 1 and
            # delays seq 1300 (`complete`) by 0.30s into a background sender thread.
            sent_1300 = Event()

            def handle_normal_fast(sock, target):
                sock.send(json.dumps(ack_frame("app-normal", target.get("expectedRunId"), 1, after_seq=0)))
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                    "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 10,
                }))

            def handle_bypass_delayed_1300(sock, target):
                sock.send(json.dumps(ack_frame("app-bypass", target.get("expectedRunId"), 1300, after_seq=0)))
                for seq_no in range(1, 1300):
                    sock.send(json.dumps({
                        "kind": "assistant_message", "provider": "antigravity",
                        "sessionId": "app-bypass", "seq": seq_no, "streamEpoch": "ep-1", "text": "x",
                    }))

                def send_late():
                    antigravity.time.sleep(0.30)
                    try:
                        sock.send(json.dumps({
                            "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                            "actualSessionId": "app-bypass", "seq": 1300, "streamEpoch": "ep-1",
                            "exitCode": 1, "success": False, "aborted": False,
                            "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 20,
                        }))
                    finally:
                        sent_1300.set()

                Thread(target=send_late, daemon=True).start()

            server_state["ws_handlers"]["app-normal"] = handle_normal_fast
            server_state["ws_handlers"]["app-bypass"] = handle_bypass_delayed_1300
            server_state["recent_terminal"] = [
                {
                    "sessionId": "app-normal", "runId": "run-normal-fast", "provider": "antigravity",
                    "startedAt": base_ms + 100, "completedAt": base_ms + 200, "lastSeq": 1,
                },
                {
                    "sessionId": "app-bypass", "runId": "run-bypass-fast", "provider": "antigravity",
                    "startedAt": base_ms + 110, "completedAt": base_ms + 210, "lastSeq": 1300,
                },
            ]

            p1 = client.poll(cursors)
            cursors = p1.cursors
            self.assertEqual(p1.discovery["coverage_gaps"], 0)
            self.assertIn("run-normal-fast", cursors.get("terminal_runs", {}))
            self.assertNotIn("run-bypass-fast", cursors.get("terminal_runs", {}))
            self.assertIn("app-bypass", cursors["runs"])
            self.assertTrue(cursors["runs"]["app-bypass"]["completed_replay"])
            self.assertEqual(cursors["runs"]["app-bypass"]["last_seq"], 1299)
            sched.record_observations(
                antigravity._annotate(p1, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            # `app-normal` already enqueued in Poll 1 without being blocked by `app-bypass`!
            by_app_p1 = {t["session"]["app_id"]: t for t in store.read()["tasks"].values()}
            self.assertEqual(by_app_p1["app-normal"]["status"], "waiting_quota")
            self.assertNotIn("app-bypass", by_app_p1)

            self.assertTrue(sent_1300.wait(2.0))
            antigravity.time.sleep(0.05)
            p2 = client.poll(cursors)
            cursors = p2.cursors
            self.assertEqual(p2.discovery["coverage_gaps"], 0)
            self.assertEqual([(e.session.app_id, e.kind, e.coverage_complete) for e in p2.events], [
                ("app-bypass", "failed", True),
            ])
            self.assertIn("run-bypass-fast", cursors.get("terminal_runs", {}))
            self.assertNotIn("app-bypass", cursors["runs"])
            sched.record_observations(
                antigravity._annotate(p2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            by_app_p2 = [t for t in store.read()["tasks"].values() if t["session"]["app_id"] == "app-bypass"]
            self.assertEqual(len(by_app_p2), 1)
            self.assertEqual(by_app_p2[0]["status"], "waiting_quota")
            self.assertEqual(by_app_p2[0]["session"]["permission_mode"], "bypassPermissions")

            # Deduplicated on subsequent poll AND across simulated sidecar restart!
            p3 = client.poll(cursors)
            self.assertEqual(p3.events, [])
            restarted_client = make_client()
            p3_restart = restarted_client.poll(p3.cursors)
            self.assertEqual(p3_restart.events, [])
            restarted_client.close()

            # 2. Delayed `chat_subscribed` ack across polls:
            set_session_step("app-bypass", native_byp, 22, (quota_blob,))
            ack_sent = Event()
            allow_ack = Event()

            def handle_delayed_ack(sock, target):
                def send_delayed_ack():
                    allow_ack.wait(2.0)
                    try:
                        sock.send(json.dumps(ack_frame("app-bypass", target.get("expectedRunId"), 2, after_seq=0)))
                        sock.send(json.dumps({
                            "kind": "assistant_message", "provider": "antigravity",
                            "sessionId": "app-bypass", "seq": 1, "streamEpoch": "ep-1", "text": "x",
                        }))
                        sock.send(json.dumps({
                            "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                            "actualSessionId": "app-bypass", "seq": 2, "streamEpoch": "ep-1",
                            "exitCode": 1, "success": False, "aborted": False,
                            "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 22,
                        }))
                    finally:
                        ack_sent.set()

                Thread(target=send_delayed_ack, daemon=True).start()

            server_state["ws_handlers"]["app-bypass"] = handle_delayed_ack
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass", "runId": "run-delayed-ack", "provider": "antigravity",
                "startedAt": base_ms + 300, "completedAt": base_ms + 350, "lastSeq": 2,
            }]
            pa1 = client.poll(cursors)
            cursors = pa1.cursors
            self.assertEqual(pa1.discovery["coverage_gaps"], 0)
            self.assertEqual([e.kind for e in pa1.events], ["started"])
            self.assertNotIn("run-delayed-ack", cursors.get("terminal_runs", {}))
            allow_ack.set()
            self.assertTrue(ack_sent.wait(2.0))
            antigravity.time.sleep(0.05)
            pa2 = client.poll(cursors)
            cursors = pa2.cursors
            self.assertEqual([(e.kind, e.coverage_complete, e.error_code) for e in pa2.events], [
                ("failed", True, STRUCTURED_QUOTA_ERROR_CODE),
            ])
            sched.record_observations(
                antigravity._annotate(pa2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            ack_tasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-delayed-ack"]
            self.assertEqual(len(ack_tasks), 1)
            self.assertEqual(ack_tasks[0]["status"], "waiting_quota")

            # 3. Disconnect mid-replay + sidecar restart resumes from persisted `(lastSeq, streamEpoch, expectedRunId)`:
            set_session_step("app-bypass", native_byp, 24, (quota_blob,))
            attempt_count = [0]

            def handle_disconnect_then_resume(sock, target):
                attempt_count[0] += 1
                if attempt_count[0] == 1:
                    sock.send(json.dumps(ack_frame("app-bypass", target.get("expectedRunId"), 4, after_seq=0)))
                    for s in (1, 2):
                        sock.send(json.dumps({
                            "kind": "assistant_message", "provider": "antigravity",
                            "sessionId": "app-bypass", "seq": s, "streamEpoch": "ep-1", "text": "x",
                        }))
                    sock.close()
                else:
                    self.assertEqual(target.get("lastSeq"), 2)
                    self.assertEqual(target.get("streamEpoch"), "ep-1")
                    self.assertEqual(target.get("expectedRunId"), "run-reconnect-restart")
                    sock.send(json.dumps(ack_frame("app-bypass", target.get("expectedRunId"), 4)))
                    sock.send(json.dumps({
                        "kind": "assistant_message", "provider": "antigravity",
                        "sessionId": "app-bypass", "seq": 3, "streamEpoch": "ep-1", "text": "x",
                    }))
                    sock.send(json.dumps({
                        "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                        "actualSessionId": "app-bypass", "seq": 4, "streamEpoch": "ep-1",
                        "exitCode": 1, "success": False, "aborted": False,
                        "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 24,
                    }))

            server_state["ws_handlers"]["app-bypass"] = handle_disconnect_then_resume
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass", "runId": "run-reconnect-restart", "provider": "antigravity",
                "startedAt": base_ms + 500, "completedAt": base_ms + 550, "lastSeq": 4,
            }]
            pr1 = client.poll(cursors)
            cursors = pr1.cursors
            self.assertEqual(pr1.discovery["coverage_gaps"], 0)
            self.assertEqual(cursors["runs"]["app-bypass"]["last_seq"], 2)
            self.assertEqual(cursors["runs"]["app-bypass"]["stream_epoch"], "ep-1")
            client.close()
            client = make_client()
            adapter.client = client
            pr2 = client.poll(cursors)
            cursors = pr2.cursors
            self.assertEqual([(e.kind, e.coverage_complete, e.error_code) for e in pr2.events], [
                ("failed", True, STRUCTURED_QUOTA_ERROR_CODE),
            ])
            sched.record_observations(
                antigravity._annotate(pr2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            rec_tasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-reconnect-restart"]
            self.assertEqual(len(rec_tasks), 1)
            self.assertEqual(rec_tasks[0]["status"], "waiting_quota")

            # 4. New-run replacement mid-replay: `run-old-stalled` never delivers complete, and `run-new-valid`
            # replaces the session before Poll 2 -> `run-old-stalled` closes as gap (not queued) and `run-new-valid` queues!
            set_session_step("app-bypass", native_byp, 26, (quota_blob,))

            def handle_stalled_then_replaced(sock, target):
                if target.get("expectedRunId") == "run-old-stalled":
                    sock.send(json.dumps(ack_frame("app-bypass", "run-old-stalled", 2, after_seq=0)))
                    sock.send(json.dumps({
                        "kind": "assistant_message", "provider": "antigravity",
                        "sessionId": "app-bypass", "seq": 1, "streamEpoch": "ep-1", "text": "x",
                    }))
                elif target.get("expectedRunId") == "run-new-valid":
                    sock.send(json.dumps(ack_frame("app-bypass", "run-new-valid", 3, after_seq=2)))
                    sock.send(json.dumps({
                        "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                        "actualSessionId": "app-bypass", "seq": 3, "streamEpoch": "ep-1",
                        "exitCode": 1, "success": False, "aborted": False,
                        "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 26,
                    }))

            server_state["ws_handlers"]["app-bypass"] = handle_stalled_then_replaced
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass", "runId": "run-old-stalled", "provider": "antigravity",
                "startedAt": base_ms + 700, "completedAt": base_ms + 750, "lastSeq": 2,
            }]
            pn1 = client.poll(cursors)
            cursors = pn1.cursors
            self.assertIn("app-bypass", cursors["runs"])
            # Now user starts & finishes `run-new-valid` at step 28!
            set_session_step("app-bypass", native_byp, 28, (quota_blob,))
            server_state["ws_handlers"]["app-bypass"] = lambda sock, target: (
                sock.send(json.dumps(ack_frame("app-bypass", "run-new-valid", 3, after_seq=2))),
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                    "actualSessionId": "app-bypass", "seq": 3, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 28,
                })),
            )
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass", "runId": "run-new-valid", "provider": "antigravity",
                "startedAt": base_ms + 800, "completedAt": base_ms + 850, "lastSeq": 3,
            }]
            pn2 = client.poll(cursors)
            cursors = pn2.cursors
            self.assertIn("run-old-stalled", cursors["terminal_runs"])
            self.assertIn("run-new-valid", cursors["terminal_runs"])
            sched.record_observations(
                antigravity._annotate(pn2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            self.assertFalse(any(
                t["run_id"] == "run-old-stalled" and t["status"] == "waiting_quota"
                for t in store.read()["tasks"].values()
            ))
            new_tasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-new-valid"]
            self.assertEqual(len(new_tasks), 1)
            self.assertEqual(new_tasks[0]["status"], "waiting_quota")

            # 5. Counterexample 2 end-to-end:
            # (a) Text-only native `step_type=17` (NO `rpc_reason`), even when WS carries `terminalCode` and quota
            # window is 100% exhausted -> MUST NOT enter `waiting_quota`, stops in `needs_attention`
            # (`antigravity_machine_code_missing`), AND manual `mark_interruption` fallback CAN still attest it!
            text_only_blob = wrap_error_step(make_details(user_msg="You have exhausted your quota on this model."))
            set_session_step("app-normal", native_norm, 12, (text_only_blob,))
            server_state["ws_handlers"]["app-normal"] = lambda sock, target: (
                sock.send(json.dumps(ack_frame("app-normal", target.get("expectedRunId"), 1, after_seq=0))),
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                    "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 12,
                })),
            )
            server_state["recent_terminal"] = [{
                "sessionId": "app-normal", "runId": "run-text-only", "provider": "antigravity",
                "startedAt": base_ms + 900, "completedAt": base_ms + 950, "lastSeq": 1,
            }]
            pt = client.poll(cursors)
            cursors = pt.cursors
            sched.record_observations(
                antigravity._annotate(pt, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            text_tasks = [t for t in store.read()["tasks"].values() if t["turn_id"] == f"agy:{native_norm}:12"]
            self.assertEqual(len(text_tasks), 1)
            self.assertEqual(text_tasks[0]["status"], "needs_attention")
            self.assertEqual(text_tasks[0]["reason"], "antigravity_machine_code_missing")

            # Manual `mark-antigravity-quota` fallback upgrades that undispatched turn to `waiting_quota` once!
            with (
                patch.object(antigravity, "FORK_URL", f"http://127.0.0.1:{http_port}"),
                patch.object(antigravity, "fork_client", side_effect=lambda *_a, **_k: make_client()),
                patch.object(antigravity, "ForkRuntime", return_value=runtime),
            ):
                marked_tid = antigravity.mark_interruption(cfg, store, "app-normal", 12)
                self.assertEqual(marked_tid, text_tasks[0]["task_id"])
                self.assertEqual(store.read()["tasks"][marked_tid]["status"], "waiting_quota")
                self.assertEqual(store.read()["tasks"][marked_tid]["interruption"]["source"], "operator_attested")
                with self.assertRaisesRegex(ConfigError, "already_marked"):
                    antigravity.mark_interruption(cfg, store, "app-normal", 12)

            # (b) Conflicting `ErrorInfo.reason` in both orders AND WS/native mismatch (`quota` vs `credits`) NEVER queue!
            for step_no, reasons_pair in (
                (14, ("QUOTA_EXHAUSTED", "RATE_LIMIT_EXCEEDED")),
                (16, ("RATE_LIMIT_EXCEEDED", "QUOTA_EXHAUSTED")),
            ):
                conflict_blob = wrap_error_step(make_details(
                    user_msg="You have exhausted your quota on this model.",
                    rpc_reasons=reasons_pair,
                ))
                set_session_step("app-normal", native_norm, step_no, (conflict_blob,))
                rid = f"run-conflict-{step_no}"
                server_state["ws_handlers"]["app-normal"] = lambda sock, target, s=step_no: (
                    sock.send(json.dumps(ack_frame("app-normal", target.get("expectedRunId"), 1, after_seq=0))),
                    sock.send(json.dumps({
                        "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                        "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                        "exitCode": 1, "success": False, "aborted": False,
                        "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": s,
                    })),
                )
                server_state["recent_terminal"] = [{
                    "sessionId": "app-normal", "runId": rid, "provider": "antigravity",
                    "startedAt": base_ms + 1000 + step_no, "completedAt": base_ms + 1010 + step_no, "lastSeq": 1,
                }]
                pc = client.poll(cursors)
                cursors = pc.cursors
                sched.record_observations(
                    antigravity._annotate(pc, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
                )
                ctasks = [t for t in store.read()["tasks"].values() if t["run_id"] == rid]
                self.assertEqual(len(ctasks), 1)
                self.assertEqual(ctasks[0]["status"], "needs_attention")
                self.assertEqual(ctasks[0]["reason"], "antigravity_conflicting_error_codes")

            # (c) Mismatched WS (`quota`) vs Native DB (`credits`) -> `antigravity_terminal_code_mismatch`, NEVER queues!
            credits_blob = wrap_error_step(make_details(rpc_reasons=("INSUFFICIENT_G1_CREDITS_BALANCE",)))
            set_session_step("app-normal", native_norm, 18, (credits_blob,))
            server_state["ws_handlers"]["app-normal"] = lambda sock, target: (
                sock.send(json.dumps(ack_frame("app-normal", target.get("expectedRunId"), 1, after_seq=0))),
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                    "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 18,
                })),
            )
            server_state["recent_terminal"] = [{
                "sessionId": "app-normal", "runId": "run-code-mismatch", "provider": "antigravity",
                "startedAt": base_ms + 1100, "completedAt": base_ms + 1150, "lastSeq": 1,
            }]
            pm = client.poll(cursors)
            cursors = pm.cursors
            sched.record_observations(
                antigravity._annotate(pm, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            mtasks = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-code-mismatch"]
            self.assertEqual(len(mtasks), 1)
            self.assertEqual(mtasks[0]["status"], "needs_attention")
            self.assertEqual(mtasks[0]["reason"], "antigravity_terminal_code_mismatch")

            # (d) Real dropped frame (`seq=2` missing between `1` and `3`) during cross-poll catch-up -> immediately
            # marks `coverage_complete=False`, finalizes into `terminal_runs`, and NEVER auto-enqueues!
            set_session_step("app-bypass", native_byp, 30, (quota_blob,))
            server_state["ws_handlers"]["app-bypass"] = lambda sock, target: (
                sock.send(json.dumps(ack_frame("app-bypass", target.get("expectedRunId"), 3, after_seq=0))),
                sock.send(json.dumps({
                    "kind": "assistant_message", "provider": "antigravity",
                    "sessionId": "app-bypass", "seq": 1, "streamEpoch": "ep-1", "text": "x",
                })),
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                    "actualSessionId": "app-bypass", "seq": 3, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                    "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 30,
                })),
            )
            server_state["recent_terminal"] = [{
                "sessionId": "app-bypass", "runId": "run-real-drop", "provider": "antigravity",
                "startedAt": base_ms + 1200, "completedAt": base_ms + 1250, "lastSeq": 3,
            }]
            pd = client.poll(cursors)
            cursors = pd.cursors
            self.assertEqual(pd.discovery["coverage_gaps"], 1)
            self.assertIn("run-real-drop", cursors.get("terminal_runs", {}))
            self.assertNotIn("app-bypass", cursors["runs"])
            self.assertFalse(pd.events[-1].coverage_complete)
            self.assertIsNone(pd.events[-1].error_code)
            sched.record_observations(
                antigravity._annotate(pd, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            self.assertFalse(any(
                t["run_id"] == "run-real-drop" and t["status"] in {"waiting_quota", "needs_attention"}
                for t in store.read()["tasks"].values()
            ))

            # 6. Reviewer regression coverage:
            # (a) Same session `app-bypass` starting a NEW live run right after `completed_replay` finished must reset
            # the server-audience WS before subscribing so live frames arriving before `chat_subscribed` never false-gap,
            # AND a live run reconnecting at `(last_seq=0, stream_epoch="ep-1")` must not enter a `replayAfterSeq` gap loop!
            set_session_step("app-bypass", native_byp, 32, (quota_blob,))
            live_phase = [0]

            def handle_live_zero_seq_reconnect(sock, target):
                live_phase[0] += 1
                if live_phase[0] == 1:
                    self.assertEqual(target.get("replayScope"), "current_run")
                    sock.send(json.dumps({
                        "kind": "chat_subscribed", "sessionId": "app-bypass", "isProcessing": True,
                        "lastSeq": 0, "replayAfterSeq": 0, "streamEpoch": "ep-1",
                        "activeRunId": "run-live-zero", "stale": False, "replayCompleteForCurrentRun": True,
                        "pendingPermissions": [], "backgroundTasks": [], "backgroundWorkPending": False,
                    }))
                    sock.close()
                else:
                    self.assertEqual(target.get("replayScope"), "current_run")
                    sock.send(json.dumps({
                        "kind": "chat_subscribed", "sessionId": "app-bypass", "isProcessing": True,
                        "lastSeq": 1, "replayAfterSeq": 0, "streamEpoch": "ep-1",
                        "activeRunId": "run-live-zero", "stale": False, "replayCompleteForCurrentRun": True,
                        "pendingPermissions": [], "backgroundTasks": [], "backgroundWorkPending": False,
                    }))
                    sock.send(json.dumps({
                        "kind": "complete", "provider": "antigravity", "sessionId": "app-bypass",
                        "actualSessionId": "app-bypass", "seq": 1, "streamEpoch": "ep-1",
                        "exitCode": 1, "success": False, "aborted": False,
                        "terminalCode": STRUCTURED_QUOTA_ERROR_CODE, "terminalNativeStep": 32,
                    }))

            server_state["recent_terminal"] = []
            server_state["running"] = [{
                "sessionId": "app-bypass", "runId": "run-live-zero", "provider": "antigravity",
                "startedAt": base_ms + 1300, "lastSeq": 0,
            }]
            server_state["ws_handlers"]["app-bypass"] = handle_live_zero_seq_reconnect
            pl1 = client.poll(cursors)
            cursors = pl1.cursors
            self.assertEqual(pl1.discovery["coverage_gaps"], 0)
            self.assertEqual(cursors["runs"]["app-bypass"]["last_seq"], 0)
            self.assertEqual(cursors["runs"]["app-bypass"]["stream_epoch"], "ep-1")
            server_state["running"][0]["lastSeq"] = 1
            pl2 = client.poll(cursors)
            cursors = pl2.cursors
            server_state["running"] = []
            self.assertEqual(pl2.discovery["coverage_gaps"], 0)
            self.assertEqual([(e.kind, e.coverage_complete, e.error_code) for e in pl2.events], [
                ("failed", True, STRUCTURED_QUOTA_ERROR_CODE),
            ])
            sched.record_observations(
                antigravity._annotate(pl2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )

            # (b) Fork v2 (`terminalCode` omitted on text-only error -> `observed` task with `turn_id=None`) upgraded
            # in-place by `mark-antigravity-quota` without duplicate task rows, AND orphan `pre_queue` outbox cleaned,
            # AND delayed `recentTerminal` catch-up after manual mark does NOT supersede the manual `waiting_quota` task!
            set_session_step("app-normal", native_norm, 20, (text_only_blob,))
            server_state["ws_handlers"]["app-normal"] = lambda sock, target: (
                sock.send(json.dumps(ack_frame("app-normal", target.get("expectedRunId"), 1, after_seq=0))),
                sock.send(json.dumps({
                    "kind": "complete", "provider": "antigravity", "sessionId": "app-normal",
                    "actualSessionId": "app-normal", "seq": 1, "streamEpoch": "ep-1",
                    "exitCode": 1, "success": False, "aborted": False,
                })),
            )
            completed_before_mark_ms = int((antigravity.time.time() - 2.0) * 1000)
            server_state["recent_terminal"] = [{
                "sessionId": "app-normal", "runId": "run-v2-text-no-code", "provider": "antigravity",
                "startedAt": base_ms + 1400, "completedAt": completed_before_mark_ms, "lastSeq": 1,
            }]
            pv2 = client.poll(cursors)
            cursors = pv2.cursors
            sched.record_observations(
                antigravity._annotate(pv2, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            v2_obs = [t for t in store.read()["tasks"].values() if t["run_id"] == "run-v2-text-no-code"]
            self.assertEqual(len(v2_obs), 1)
            self.assertEqual(v2_obs[0]["status"], "observed")
            self.assertEqual(v2_obs[0]["reason"], "antigravity_machine_code_missing")

            with (
                patch.object(antigravity, "FORK_URL", f"http://127.0.0.1:{http_port}"),
                patch.object(antigravity, "fork_client", side_effect=lambda *_a, **_k: make_client()),
                patch.object(antigravity, "ForkRuntime", return_value=runtime),
            ):
                upgraded_tid = antigravity.mark_interruption(cfg, store, "app-normal", 20)
            self.assertEqual(upgraded_tid, v2_obs[0]["task_id"])
            self.assertEqual(store.read()["tasks"][upgraded_tid]["status"], "waiting_quota")
            # Verify zero orphan 0-task pending notification groups exist in `notification_outbox`!
            final_state = store.read()
            for gid, outbox in final_state["notification_outbox"].items():
                if outbox.get("pending"):
                    group_tasks = [t for t in final_state["tasks"].values() if t.get("group_id") == gid]
                    self.assertGreater(len(group_tasks), 0)

            # Simulate a delayed `recentTerminal` catch-up arriving AFTER the operator marked step 20:
            # Because `completedAt` preceded `interrupted_at` of the manual mark, `"started"` MUST NOT supersede it!
            server_state["recent_terminal"] = [{
                "sessionId": "app-normal", "runId": "run-v2-delayed-after-mark", "provider": "antigravity",
                "startedAt": base_ms + 1405, "completedAt": completed_before_mark_ms, "lastSeq": 1,
            }]
            plate = client.poll(cursors)
            cursors = plate.cursors
            sched.record_observations(
                antigravity._annotate(plate, runtime, client=client, adapter=adapter, facts=facts, policy="structured_auto")
            )
            self.assertEqual(store.read()["tasks"][upgraded_tid]["status"], "waiting_quota")
