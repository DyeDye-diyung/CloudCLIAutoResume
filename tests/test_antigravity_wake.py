"""Isolated 3102 wake lifecycle with real native readers and strict frame construction."""
from datetime import UTC, datetime
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import patch
from uuid import uuid4

from cloudcli_autoresume import autoresearch_wake as wake
from cloudcli_autoresume.cloudcli import ObservationBatch
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.providers.base import RunEvent, Session
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore


def iso(timestamp):
    return datetime.fromtimestamp(timestamp, UTC).isoformat()


class AntigravityWakeTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.store = StateStore(self.root / "sidecar")
        self.fork = wake.fork_store(self.store)
        self.cfg = Config(wake_entries=[wake.AGY], wake_roots=[str(self.root)], antigravity_enabled=True)
        self.now = time.time()
        self.native = str(uuid4())
        self.session = Session("TEST", "antigravity", "project", "", str(self.root), "", self.native,
                               running=False, background_active=False, archived=False)
        self.log = self.root / "brain" / self.native / ".system_generated/logs/transcript.jsonl"
        self.log.parent.mkdir(parents=True)
        self.db = self.root / "conversation_summaries.db"
        with sqlite3.connect(self.db) as conn:
            conn.execute("CREATE TABLE conversation_summaries (conversation_id, workspace_uris, "
                         "last_user_input_step_index, not_fully_idle, killed, app_data_dir)")
            conn.execute("INSERT INTO conversation_summaries VALUES (?, ?, -1, 0, 0, ?)",
                         (self.native, self.root.as_uri(), self.root.name))
        self.runtime = self.enterContext(patch.object(wake, "ForkRuntime")).return_value
        self.runtime.native_root = self.root
        self.runtime.inspect.return_value = dict(status="verified", strict_resume=True, strict_unrestricted_resume=True)
        self.client = self.enterContext(patch.object(wake, "fork_client")).return_value
        self.client.session_state.return_value = self.session
        self.client.is_orchestrated_worker.return_value = False
        self.client.idle_without_approvals.return_value = True
        self.selection = dict(provider="antigravity", sessionId="TEST", source="session",
                              model="gemini-4-neon", effort="high", permissionMode="acceptEdits")
        catalog = dict(provider="antigravity", models={"OPTIONS": [
            dict(value="gemini-4-neon", isCustom=False, effort=dict(values=[dict(value="high")]))]})
        self.client._data.side_effect = lambda path: self.selection if path.endswith("active-model") else catalog
        self.socket = self.client._open_socket.return_value
        self.socket.recv.side_effect = TimeoutError
        self.wx = self.enterContext(patch.object(wake, "send_wechat", return_value=True))
        self.meter = self.enterContext(patch.object(wake.agy, "_meter_for_model", side_effect=AssertionError))
        self.quota = self.enterContext(patch.object(wake.agy.AntigravityAdapter, "read_quota", side_effect=AssertionError))
        self.enterContext(patch.object(wake, "read_control", side_effect=lambda root, cmd, *a:
                          dict(requests=[self.view], unavailable_projects=[]) if cmd.endswith("pending") else self.view))

    def native_turn(self, step, at, content):
        with sqlite3.connect(self.db) as conn:
            conn.execute("UPDATE conversation_summaries SET last_user_input_step_index=?", (step or -1,))
        with self.log.open("a") as stream:
            for row in (dict(type="USER_INPUT", step_index=step, content=content, created_at=iso(at)),
                        dict(type="PLANNER_RESPONSE", step_index=step+1, model="gemini-4-neon-high")):
                print(json.dumps(row), file=stream)
        mode = self.selection["permissionMode"]
        self.selection["lastTurnProvenance"] = dict(
            nativeId=self.native, sessionId="TEST", projectPath=str(self.root), nativeStep=step,
            nativeModel="gemini-4-neon-high", permissionMode=mode,
            skipPermissions=mode == "bypassPermissions", unrestrictedRevoked=False)

    def register(self, step=0, *, end="completed"):
        self.rid = "wake-" + uuid4().hex
        if not step:
            self.native_turn(0, self.now-3, "TEST")
        self.view = dict(
            request_id=self.rid, purpose="continue_research", schema_version=wake.SCHEMA,
            runtime_root=str(self.root), target_id="one", project_id="topic", target_kind="task",
            created_event_id="evt-" + uuid4().hex, created_seq=3, registered_seq=4, launch="RUNNING_SYSTEMD_USER",
            registered_at=iso(self.now-1), dispatch_status="UNKNOWN", request_status="REGISTERED",
            target_status="COMPLETE", ready=True, reason=dict(code="RESEARCH_READY"),
            origin=dict(provider="antigravity", source="ANTIGRAVITY_SOURCE_METADATA+transcript",
                        native_thread_id=self.native, turn_id=f"agy:{self.native}:{step}",
                        verification="SIDECAR_REQUIRED", entry=None, web_project_id=None, web_session_id=None, run_id=None))
        events = [RunEvent(self.session, kind, at, run_id=f"run-{step}", coverage_complete=True,
                           started_at=self.now-4) for kind, at in (("started", self.now-4), (end, self.now))]
        Scheduler(self.fork, self.cfg, {}, None, peer_store=self.store).record_observations(
            ObservationBatch({}, events, {}))

    def poll(self, mode="auto"):
        wake.WakePoll(self.cfg, self.store, mode, Event(), clock=lambda: self.now).run()
        self.meter.assert_not_called()
        self.quota.assert_not_called()
        state = self.store.read()
        self.assertFalse(state["notification_outbox"] or self.fork.read()["notification_outbox"])
        self.assertNotIn("继续此前", json.dumps(state, ensure_ascii=False))
        jobs = state["wake_poll"]["preview"] if mode == "dry-run" else state["wakes"]
        return jobs[self.rid]

    def test_two_rounds_lost_ack_restart_and_notice(self):
        for i, step in enumerate((0, 6)):
            self.register(step)
            self.assertEqual(self.poll("dry-run")["status"], "ready")
            self.assertEqual(self.poll()["status"], "intent")
            frame = json.loads(self.socket.send.call_args.args[0])
            self.assertEqual(frame["sessionId"], "TEST")
            self.assertEqual(frame["options"], dict(model="gemini-4-neon", effort="high", permissionMode="acceptEdits"))
            self.assertEqual(frame["strictAntigravityResume"]["nativeStep"], step)
            self.assertEqual(frame["strictAntigravityResume"]["requestId"], self.rid[5:])
            self.assertEqual(self.poll()["status"], "intent")
            self.native_turn(step+6, self.now+.2, frame["content"])
            self.now += 3
            self.assertEqual(self.poll()["status"], "confirmed")
            self.assertEqual(self.poll()["status"], "confirmed")
            self.assertEqual(self.socket.send.call_count, i+1)
            self.assertEqual(self.wx.call_count, i+1)
            self.assertIn("3102 Antigravity", self.wx.call_args.args[1])

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_strict_diagnosis_and_repair_turn(self):
        self.selection["permissionMode"] = "bypassPermissions"
        self.register()
        self.view.update(target_kind="group", diagnosis_capable=True, target_status="NEEDS_AGENT",
                         reason=dict(code="AGENT_DIAGNOSIS_READY"), wake_kind="diagnose_failure")
        self.assertEqual(self.poll()["status"], "intent")
        frame = json.loads(self.socket.send.call_args.args[0])
        self.assertIn("group=one", frame["content"])
        self.assertEqual(frame["strictAntigravityResume"]["permissionMode"], "bypassPermissions")
        self.native_turn(6, self.now+.2, frame["content"])
        self.now += 3
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertIn("开始异常诊断", self.wx.call_args.args[1])
        self.register(6)
        self.view.update(wake_kind="continue_research", diagnosis_capable=True)
        self.assertEqual(self.poll()["status"], "intent")
        frame = json.loads(self.socket.send.call_args.args[0])
        self.assertEqual(frame["strictAntigravityResume"]["nativeStep"], 6)
        self.native_turn(12, self.now+.2, frame["content"])
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.socket.send.call_count, 2)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_diagnosis_invalidated_at_last_idle_check(self):
        self.register()
        self.view.update(diagnosis_capable=True, target_status="NEEDS_AGENT",
                         reason=dict(code="AGENT_DIAGNOSIS_READY"), wake_kind="diagnose_failure")

        def invalidate(app):
            self.view = dict(self.view, request_status="INVALIDATED")
            return True

        self.client.idle_without_approvals.side_effect = invalidate
        self.assertEqual(self.poll()["status"], "cancelled")
        self.socket.send.assert_not_called()
        self.wx.assert_not_called()

    def test_bypass_revocation_and_pending_approval(self):
        self.selection["permissionMode"] = "bypassPermissions"
        self.register()
        self.assertEqual(self.poll("dry-run")["status"], "ready")
        self.client.idle_without_approvals.return_value = False
        self.assertEqual(self.poll()["reason"], "approval_or_activity_pending")
        self.selection["lastTurnProvenance"]["unrestrictedRevoked"] = True
        self.assertEqual(self.poll()["status"], "cancelled")
        self.socket.send.assert_not_called()

    def test_manual_takeover_and_local_cancel(self):
        self.register()
        self.view.update(ready=False, reason=dict(code="WAITING"))
        self.assertEqual(self.poll()["status"], "waiting")
        self.native_turn(6, self.now+.2, "manual")
        self.assertEqual(self.poll()["reason"], "newer_native_turn")
        self.now += 3
        self.register(6)
        self.client.is_orchestrated_worker.return_value = True
        self.assertEqual(self.poll()["reason"], "worker_or_identity_unverified")
        self.assertTrue(wake.cancel_wake(self.store, self.rid))
        self.assertEqual(self.poll()["status"], "cancelled")
        self.socket.send.assert_not_called()
        self.wx.assert_not_called()

    def native_error(self, *, recovered=False):
        directory = self.root / "conversations"
        directory.mkdir()
        with sqlite3.connect(directory / f"{self.native}.db") as conn:
            conn.execute("CREATE TABLE steps (idx INTEGER PRIMARY KEY, step_type, step_format, step_payload)")
            # User, planner, then a terminal user-visible Cortex error without a machine code.
            conn.executemany("INSERT INTO steps VALUES (?, ?, 0, ?)", [
                (0, 14, b""), (1, 15, b""), (2, 17, bytes.fromhex("c201041a002801")),
            ])
            if recovered:
                conn.execute("INSERT INTO steps VALUES (3, 15, 0, NULL)")

    def test_native_terminal_error_overrides_web_success(self):
        self.register()
        self.native_error()
        job = self.poll()
        self.assertEqual((job["status"], job["reason"]), ("cancelled", "antigravity_native_turn_failed"))
        self.socket.send.assert_not_called()
        self.wx.assert_not_called()

    def test_recovered_native_error_is_not_terminal(self):
        self.register()
        self.native_error(recovered=True)
        self.assertEqual(self.poll("dry-run")["status"], "ready")

    def test_terminal_cancelled(self):
        self.register(end="cancelled")
        self.assertEqual(self.poll()["status"], "cancelled")
        self.socket.send.assert_not_called()

    def test_model_selection_changed(self):
        self.register()
        self.selection["effort"] = "low"
        self.assertEqual(self.poll()["status"], "cancelled")
        self.socket.send.assert_not_called()

    def check_exact(self, *, diagnosis=False, isolated=False, legacy=False, pause=False):
        self.register()
        if diagnosis:
            self.view.update(diagnosis_capable=True, target_status="NEEDS_AGENT",
                             reason=dict(code="AGENT_DIAGNOSIS_READY"), wake_kind="diagnose_failure")
        if pause:
            self.view.update(target_kind="group", diagnosis_capable=True, pause_assessment_capable=True,
                             target_status="PAUSED", pause_cause="PLATFORM_RETRIES_EXHAUSTED",
                             reason=dict(code="PAUSE_ASSESSMENT_READY"), wake_kind="assess_pause")
        mode = "resume" if isolated else "auto"
        if isolated:
            self.cfg.resume_session_ids.append("TEST")
        self.assertEqual(self.poll(mode)["status"], "intent")
        if legacy:
            with self.store.edit() as state:
                job = state["wakes"][self.rid]
                del job["wake_kind"], job["template_version"]
        frame = json.loads(self.socket.send.call_args.args[0])
        body = frame["content"]
        if pause:
            strict = frame["strictAntigravityResume"]
            self.assertEqual((strict["nativeStep"], strict["permissionMode"]), (0, "acceptEdits"))
            self.assertIn("PAUSE_ASSESSMENT_TEST_OK" if isolated else "group=one", body)
        initial = self.log.read_bytes()
        for content in ("引用 " + body, body + " 请解释", '"' + body + '"', body[:-2] + "xx]",
                        "<USER_REQUEST>\n" + body + " 引用\n</USER_REQUEST>",
                        "<USER_REQUEST>\n" + body + "\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nmeta\n"
                        "</ADDITIONAL_METADATA>\n引用"):
            self.log.write_bytes(initial)
            self.native_turn(6, self.now+.1, content)
            self.assertEqual(self.poll(mode)["status"], "intent")
            self.wx.assert_not_called()
        self.log.write_bytes(initial)
        wrapped = "<USER_REQUEST>\n" + body + "\n</USER_REQUEST>"
        if diagnosis or pause:
            wrapped += "\n<ADDITIONAL_METADATA>\nmeta\n</ADDITIONAL_METADATA>"
        self.native_turn(6, self.now+.1, wrapped)
        self.assertEqual(self.poll(mode)["status"], "confirmed")
        self.assertEqual(self.socket.send.call_count, 1)
        self.assertEqual(self.wx.call_count, int(not isolated))

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_exact_pause(self):
        self.check_exact(pause=True)
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertIn("开始保护性暂停评估", self.wx.call_args.args[1])
        self.assertEqual(self.socket.send.call_count, 1)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_exact_pause_isolated(self):
        self.check_exact(pause=True, isolated=True)

    def test_exact_legacy(self):
        self.check_exact(legacy=True)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_exact_diagnosis(self):
        self.check_exact(diagnosis=True)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_exact_test_marker(self):
        self.check_exact(isolated=True, diagnosis=True)
