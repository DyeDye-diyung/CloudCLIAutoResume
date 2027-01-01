"""No live endpoints, credentials, training, or notifications."""
from dataclasses import replace
from datetime import datetime, UTC
import json
import os
from pathlib import Path
import sys
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import patch

import test_fork_codex_e2e as fixtures
from cloudcli_autoresume import autoresearch_wake as wake
from cloudcli_autoresume.antigravity import capture_peer_codex_baseline
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.providers.recovery import CodexRecovery
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore


real_control = wake.read_control
DEFAULT_CLI = wake.DEV_CONTROL if wake.DEV_CONTROL.is_file() else wake.CONTROL
AR = Path(os.environ.get("AUTORESEARCH_TEST_DIR", DEFAULT_CLI.parents[1])).resolve()
CONTROL = AR / "bin/researchctl"
DIAGNOSIS = dict(diagnosis_capable=True, target_status="NEEDS_AGENT", ready=True,
                 reason=dict(code="AGENT_DIAGNOSIS_READY"), wake_kind="diagnose_failure")


PAUSE = dict(diagnosis_capable=True, pause_assessment_capable=True, target_status="PAUSED", ready=True,
             reason=dict(code="PAUSE_ASSESSMENT_READY"), wake_kind="assess_pause", pause_cause="MAX_GENERATIONS")
EXAMPLES = wake.DEV_CONTROL.parents[2] / "10A-examples.json"


class WakeTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = StateStore(self.root / "state")
        self.config = Config(wake_entries=[wake.OFFICIAL, wake.FORK], wake_roots=[tmp.name],
                             wechat_enabled=False, antigravity_enabled=True)
        self.gateways, self.clients, self.pairs = {}, {}, {}
        self.wx = self.enterContext(patch.object(wake, "send_wechat", return_value=True))
        self.quota = self.enterContext(patch.object(CodexAdapter, "read_quota", side_effect=AssertionError))
        self.binding = self.enterContext(patch.object(CodexRecovery, "_scope", side_effect=AssertionError))
        self.now = time.time()
        self.thread = fixtures._uuid7_for_unix_ms(int(self.now * 1000), 1)
        self.rows = []
        for entry, version, origin in ((wake.OFFICIAL, "1.37.15", wake.OFFICIAL_CODEX_ORIGIN),
                                       (wake.FORK, "2.37.1", wake.FORK_CODEX_ORIGIN)):
            gw = fixtures._MockCloudCLIGateway(fork=entry == wake.FORK, token="test",
                                              project_path=tmp.name, version=version)
            self.addCleanup(gw.close)
            self.gateways[entry] = gw
            client = self.clients[entry] = fixtures.CloudCLIClient(
                gw.base_url, token=gw.token, timeout=1.5, antigravity_fork=gw.fork, research_wake=True,
            )
            client._ws_url = gw.ws_url
            self.addCleanup(client.close)
            recovery = CodexRecovery(client, self.root / "auth.json", None, allowed_origins=(origin,))
            self.pairs[entry] = recovery, CodexAdapter()
        self.enterContext(patch.object(wake, "_connections", return_value=self.pairs))
        self.reader_patch = patch.object(wake, "read_control", side_effect=self.read)
        self.control = self.reader_patch.start()
        self.addCleanup(self.reader_patch.stop)

    def read(self, root, *args):
        if args[0].endswith("pending"):
            return dict(requests=self.rows, unavailable_projects=[])
        return next(row for row in self.rows if row["request_id"] == args[-1])

    def setup_run(self, entry=wake.FORK, *, external=False, status="completed", view=None, shared=False,
                  terminal=None, successor=None):
        self.entry = entry
        self.peer = wake.OFFICIAL if entry == wake.FORK else wake.FORK
        self.app = "test-" + entry
        self.gw = self.gateways[entry]
        self.mirror = self.gateways[self.peer]
        self.permission = "acceptEdits" if entry == wake.OFFICIAL else "bypassPermissions"
        self.origin = wake.OFFICIAL_CODEX_ORIGIN if entry == wake.OFFICIAL else wake.FORK_CODEX_ORIGIN
        if shared:
            self.origin = wake.FORK_CODEX_ORIGIN if entry == wake.OFFICIAL else wake.OFFICIAL_CODEX_ORIGIN
        if view:
            self.thread = view["origin"]["native_thread_id"]
            self.now = datetime.fromisoformat(view["registered_at"]).timestamp() + 1
        stamp = int((self.now - 3) * 1000)
        turn_id = view["origin"]["turn_id"] if view else fixtures._uuid7_for_unix_ms(stamp, 2)
        self.turn = dict(turn_id=turn_id, started_at=stamp / 1000 + .1, status=status,
                         permission_mode=self.permission, finished_at=self.now - .2, five_hour_pct=10)
        if successor:
            self.assertEqual(turn_id, successor["turn_id"])
            stamp = int((successor["started_at"] - .1) * 1000)
            self.turn = dict(successor, finished_at=self.now - .2)
        self.write(self.turn)
        self.gw.add_session(self.app, provider_id=self.thread, source="session", model="gpt-6.3-astra",
                            permission_mode=self.permission, effort="high")
        if shared:
            self.mirror.add_session("prior-session", provider_id=self.thread, source="session",
                                    model="gpt-6.3-astra", effort="medium", permission_mode="default")
        else:
            self.mirror.add_session(self.thread, provider_id=self.thread)
        self.gw.running[self.app] = dict(sessionId=self.app, provider="codex", startedAt=stamp,
                                         lastSeq=1, runId="test-" + turn_id, canInterrupt=not external)
        self.gw.ws_frames_by_session[self.app] = [
            dict(sessionId=self.app, seq=1, provider="codex", kind="complete", actualSessionId=self.app,
                 streamEpoch=self.gw.stream_epoch,
                 **(dict(aborted=False, success=True, exitCode=0) if terminal is None else terminal))]
        store = self.store if entry == wake.OFFICIAL else wake.fork_store(self.store)
        client = self.clients[entry]
        cursors = dict(version=1, baseline_ms=stamp - 1000, runs={}, origin=client._base_url, user_id=1)
        client.close()
        with patch("cloudcli_autoresume.cloudcli.time.time", return_value=self.now):
            batch = client.poll(cursors)
        Scheduler(store, self.config, {}, None, peer_baseline_capture=lambda session:
                  capture_peer_codex_baseline(lambda: self.clients[self.peer], session)).record_observations(batch)
        self.gw.running.clear()
        if terminal is not None:
            self.assertEqual(batch.events[-1].kind, "observed")
            self.assertFalse(batch.events[-1].coverage_complete)
            Scheduler(store, self.config, {}, None).record_observations(client.poll(batch.cursors))
        self.rows = [view or dict(
            request_id="wake-" + "1" * 32, purpose="continue_research", schema_version=wake.SCHEMA,
            runtime_root=str(self.root), target_id="one", project_id="topic", target_kind="task",
            created_event_id="evt-" + "1" * 32, created_seq=3, registered_seq=4, launch="RUNNING_SYSTEMD_USER",
            registered_at=datetime.fromtimestamp(self.now - 1, UTC).isoformat(),
            origin=dict(provider="codex", source="CODEX_THREAD_ID+rollout", native_thread_id=self.thread,
                        turn_id=turn_id, verification="SIDECAR_REQUIRED", entry=None, web_project_id=None,
                        web_session_id=None, run_id=None), dispatch_status="UNKNOWN",
            request_status="REGISTERED", target_status="COMPLETE", ready=True, reason=dict(code="RESEARCH_READY"))]
        self.rid = self.rows[0]["request_id"]

    def write(self, *turns):
        fixtures._write_rollout(self.root, self.thread, str(self.root),
                                originator=self.origin[0], source=self.origin[1], turns=list(turns))

    def receipt(self, msg, seq=1):
        successor = dict(self.turn, turn_id=fixtures._uuid7_for_unix_ms(int(self.now * 1000), 8),
                         started_at=self.now + .2, finished_at=self.now + 2,
                         user_message=msg["content"], work_started=True)
        self.successor = successor
        self.write(self.turn, successor)

    def poll(self, mode="auto"):
        wake.WakePoll(self.config, self.store, mode, Event(), clock=lambda: self.now).run()
        self.quota.assert_not_called()
        self.binding.assert_not_called()
        state = self.store.read()
        self.assertFalse(state["notification_outbox"])
        self.assertFalse(wake.fork_store(self.store).read()["notification_outbox"])
        for private in ("请按原运行根", "本次接续仅用于诊断", "PRIVATE_TEST"):
            self.assertNotIn(private, json.dumps(state, ensure_ascii=False))
        if mode in ("dry-run", "observe"):
            return state["wake_poll"]["preview"][self.rid]
        return state.get("wakes", {}).get(self.rid)

    @unittest.skipUnless(EXAMPLES.is_file(), "requires 10A examples")
    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_contract_examples(self):
        cases = json.loads(EXAMPLES.read_text())["cases"]
        self.assertEqual(len(cases), 17)
        valid = {"complete": wake.CONTINUE, "training-error": wake.DIAGNOSE,
                 "waiting-max-generations": None, "settling": None, "disabled-max-generations": None,
                 "max-generations": wake.ASSESS, "lifecycle-finalize": wake.ASSESS,
                 "platform-single": wake.ASSESS, "platform-sharded_task": wake.ASSESS,
                 "platform-experiment_group": wake.ASSESS}
        self.assertTrue(valid.keys() <= cases.keys())
        for case, example in cases.items():
            with self.subTest(case=case):
                view = example["status"]
                if case in valid:
                    self.assertEqual(example["pending"]["requests"], [view])
                    wake.identity(view["runtime_root"], view)
                    self.assertEqual(wake.ready(view), valid[case])
                else:
                    self.assertFalse(example["pending"]["requests"])
                    with self.assertRaises(wake.Hold) as stop:
                        wake.ready(view)
                    self.assertEqual(stop.exception.status, "cancelled")

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_rejects_noncanonical_and_old_wait(self):
        self.setup_run()
        row = self.rows[0]
        for key, values in {
                "pause_cause": [None, "USER_PAUSE", "UNKNOWN", "BUDGET_EXHAUSTED", "H100"],
                "diagnosis_capable": [None, False, 1], "pause_assessment_capable": [None, False, 1],
                "target_status": ["PAUSING", "UNKNOWN", "NEEDS_AUTH", "CANCELLED", "BUDGET_EXHAUSTED"],
                "reason": [dict(code="TARGET_PAUSED"), dict(code="RELEASE_UNCONFIRMED")],
                "request_status": ["SUPERSEDED", "INVALIDATED", "INLINE", "CANCELLED"],
                "ready": [False, 1], "wake_kind": [None, wake.DIAGNOSE]}.items():
            for value in values:
                with self.subTest(key=key, value=value):
                    candidate = dict(row, **PAUSE)
                    if value is None:
                        del candidate[key]
                    else:
                        candidate[key] = value
                    try:
                        self.assertIsNone(wake.ready(candidate))
                    except wake.Hold as stop:
                        self.assertEqual(stop.status, "cancelled")
        row.update(diagnosis_capable=True, ready=False, target_status="RUNNING", reason=dict(code="WAITING"))
        self.assertEqual(self.poll()["status"], "waiting")
        row.update(PAUSE)
        self.assertEqual(self.poll()["reason"], "legacy_registration")
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ)
    def test_pause_official_wait_fallback_and_notice(self):
        os.environ.pop(wake.DIAGNOSIS_FLAG, None)
        self.setup_run(wake.OFFICIAL)
        self.config = replace(self.config, wechat_enabled=True, wake_diagnosis_enabled=True)
        row = self.rows[0]
        row.update(diagnosis_capable=True, pause_assessment_capable=True, ready=False,
                   target_status="RUNNING", reason=dict(code="WAITING"), logs="PRIVATE_TEST")
        job = self.poll()
        self.assertEqual(job["status"], "waiting")
        reg = job["registration"]
        row.update(target_status="PAUSED", pause_cause="MAX_GENERATIONS")
        for code in sorted(wake.PAUSE_PENDING):
            row.update(reason=dict(code=code))
            self.assertEqual(self.poll()["reason"], "pause_evidence_unverified")
        self.wx.assert_not_called()
        self.now += 121
        self.poll()
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("尚未派发", self.wx.call_args.args[1])
        row.update(PAUSE)
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"):
            self.assertEqual(self.poll()["status"], "waiting")
        self.control.side_effect = lambda root, *a: (dict(self.read(root, *a), diagnosis_enabled=False)
            if a[0].endswith("pending") else self.read(root, *a))
        self.assertEqual(self.poll()["status"], "waiting")
        self.assertFalse(self.gw.received_sends)

        def offline(root, *args):
            if args[0].endswith("pending"):
                raise TimeoutError
            return self.read(root, *args)

        self.control.side_effect = offline
        self.control.reset_mock()
        self.gw.on_chat_send = self.receipt
        job = self.poll()
        self.assertEqual(sum(c.args[1].endswith("status") for c in self.control.call_args_list), 2)
        self.assertEqual(job["registration"], reg)
        self.assertEqual((job["status"], job["wake_kind"], job["pause_cause"]),
                         ("confirmed", wake.ASSESS, "MAX_GENERATIONS"))
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.wx.call_count, 2)
        self.assertIn("开始保护性暂停评估", self.wx.call_args.args[1])
        frame, = self.gw.received_sends
        self.assertEqual(frame["options"], dict(model="gpt-6.3-astra", effort="high", permissionMode="acceptEdits"))
        for part in ("max_generations", "上限为 1", "停下通知用户", "不得使用 --repair-of", self.rid):
            self.assertIn(part, frame["content"])
        self.assertNotIn("PRIVATE_TEST", frame["content"])
        self.assertFalse(self.mirror.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_fork_late_receipt(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        row = self.rows[0]
        row.update(PAUSE, pause_cause="LIFECYCLE_FINALIZE")
        job = self.poll()
        self.assertEqual((job["status"], job["wake_kind"], job["template_version"]), ("intent", wake.ASSESS, 1))
        frame, = self.gw.received_sends
        self.assertEqual(frame["options"]["permissionMode"], "bypassPermissions")
        self.wx.assert_not_called()
        row.update(request_status="SUPERSEDED", wake_kind=wake.CONTINUE)
        self.now += 121
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"):
            self.receipt(dict(frame, content=wake.message(job["registration"], kind=wake.DIAGNOSE)))
            self.assertEqual(self.poll()["status"], "unknown")
            self.poll()
            self.wx.assert_called_once()
            self.assertIn("未确认", self.wx.call_args.args[1])
            self.assertIn("保护性暂停评估", self.wx.call_args.args[1])
            self.receipt(frame)
            self.assertEqual(self.poll()["status"], "confirmed")
            self.poll()
        self.assertEqual(self.wx.call_count, 2)
        self.assertEqual(len(self.gw.received_sends), 1)
        self.assertFalse(self.mirror.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_changed_before_claim_and_user_cancel(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        row = self.rows[0]
        row.update(PAUSE)
        for change in (dict(pause_cause="LIFECYCLE_FINALIZE"), dict(ready=False),
                       dict(target_id="other"), dict(request_status="CANCELLED")):
            self.control.side_effect = lambda root, *args: (
                self.read(root, *args) if args[0].endswith("pending") else dict(row, **change))
            job = self.poll()
            self.assertEqual(job["status"], "cancelled" if "request_status" in change else "waiting")
        self.control.side_effect = self.read
        self.now += 121
        self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_pending_then_user_stop(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        row = self.rows[0]
        row.update(PAUSE, ready=False, reason=dict(code="SETTLEMENT_PENDING"))
        self.assertEqual(self.poll()["status"], "waiting")
        self.now += 121
        row.update(request_status="INVALIDATED", reason=dict(code="TARGET_PAUSE"))
        self.assertEqual(self.poll()["status"], "cancelled")
        row.update(PAUSE, request_status="REGISTERED")
        self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_evidence_and_missing_observation(self):
        self.setup_run(external=True)
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(PAUSE, ready=False, reason=dict(code="SETTLEMENT_UNKNOWN"))
        self.assertEqual(self.poll()["reason"], "foreground_run_unverified")
        self.now += 121
        self.poll()
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("共享账本", self.wx.call_args.args[1])
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_evidence_recheck_outage_and_cancellation(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        row = self.rows[0]
        row.update(PAUSE, ready=False, reason=dict(code="RELEASE_UNCONFIRMED"))
        self.poll()
        self.now += 121

        def failure(root, *args):
            if args[0].endswith("status"):
                raise TimeoutError
            return self.read(root, *args)

        self.control.side_effect = failure
        self.poll()
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("无法核实登记", self.wx.call_args.args[1])
        self.control.side_effect = lambda root, *a: (dict(row, request_status="CANCELLED")
            if a[0].endswith("status") else self.read(root, *a))
        self.poll()
        self.wx.assert_called_once()
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_unknown_settlement_lost_web(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(PAUSE, ready=False, reason=dict(code="SETTLEMENT_UNKNOWN"))
        with patch.object(self.clients[self.entry], "session_state", return_value=None):
            self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_called_once()
        self.assertIn("原会话不可用", self.wx.call_args.args[1])
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_pause_quota_approval_and_peer_takeover(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(PAUSE)
        with self.store.edit() as state:
            state["tasks"]["other"] = dict(session=dict(provider="codex", provider_id=self.thread), status="ready")
        self.assertEqual(self.poll()["reason"], "quota_recovery_pending")
        with self.store.edit() as state:
            del state["tasks"]["other"]
        with patch.object(self.clients[self.entry], "idle_without_approvals", return_value=False):
            self.assertEqual(self.poll()["reason"], "approval_or_activity_pending")
            self.now += 121
            self.poll()
            self.poll()
        self.wx.assert_called_once()
        self.assertIn("未能派发", self.wx.call_args.args[1])
        self.mirror.sessions[self.thread]["effort"] = "medium"
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends or self.mirror.received_sends)

    def test_official_unmetered_dry_run_restart_and_confirm(self):
        self.config = replace(self.config, wechat_enabled=True)
        self.setup_run(wake.OFFICIAL)
        for mode in ("observe", "dry-run"):
            self.assertEqual(self.poll(mode)["status"], "ready")
            self.assertNotIn("wakes", self.store.read())
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)
        self.wx.assert_called_once()
        self.assertIn(self.rid, self.wx.call_args.args[1])
        self.assertNotIn("额度", self.wx.call_args.args[1])
        msg = self.gw.received_sends[0]
        self.assertEqual(msg["options"], dict(model="gpt-6.3-astra", effort="high", permissionMode=self.permission))
        self.assertIn(self.rid, msg["content"])
        self.assertNotIn("额度", msg["content"])
        self.assertFalse(self.mirror.received_sends)

    def test_official_compact_complete_requires_exact_native_work(self):
        self.setup_run(wake.OFFICIAL, terminal={})
        self.assertEqual(self.poll()["reason"], "native_terminal_unverified")
        self.assertFalse(self.gw.received_sends)
        self.turn.update(user_message="TEST", work_started=True)
        self.write(self.turn)
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)

    def test_partial_abort_is_not_compact_completion(self):
        self.setup_run(wake.OFFICIAL, terminal=dict(aborted=True))
        self.write(dict(self.turn, user_message="TEST", work_started=True))
        self.assertEqual(self.poll()["reason"], "foreground_coverage_incomplete")
        self.assertFalse(self.gw.received_sends)

    def test_compact_completion_then_local_takeover_before_native_start(self):
        self.setup_run(wake.OFFICIAL, terminal={})
        self.write(dict(self.turn, user_message="TEST", work_started=True))
        self.gw.running[self.app] = dict(sessionId=self.app, provider="codex",
                                          startedAt=int(self.now * 1000), lastSeq=0)
        self.assertEqual(self.poll()["reason"], "web_session_active")
        self.gw.running.clear()
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_passive_mirror_becomes_active_before_dispatch(self):
        self.setup_run(wake.OFFICIAL, terminal={})
        self.write(dict(self.turn, user_message="TEST", work_started=True))
        self.assertEqual(self.poll("dry-run")["status"], "ready")
        self.mirror.running[self.thread] = dict(sessionId=self.thread, provider="codex",
                                               startedAt=int(self.now * 1000), lastSeq=0, runId="takeover")
        self.assertEqual(self.poll()["reason"], "superseded")
        self.assertFalse(self.gw.received_sends)
        self.assertFalse(self.mirror.received_sends)

    def test_fork_receipt_lost_restart_reconcile(self):
        self.setup_run()
        client = self.clients[self.entry]
        send = client.send_resume

        def disconnect(*args, **kw):
            send(*args, **kw)
            raise TimeoutError
        with patch.object(client, "send_resume", disconnect):
            self.assertEqual(self.poll()["status"], "unknown")
        self.now += 130
        self.assertEqual(self.poll()["status"], "unknown")
        self.receipt(self.gw.received_sends[0])
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)
        self.assertFalse(self.mirror.received_sends)

    def test_isolated_resume_silent_and_same_turn_duplicate(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True, resume_session_ids=[self.app])
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll("resume")["status"], "confirmed")
        self.rows[0]["request_id"] = self.rid = "wake-" + "a" * 32
        self.write(self.turn)
        self.assertEqual(self.poll()["reason"], "turn_already_dispatched")
        self.wx.assert_not_called()
        self.assertEqual(len(self.gw.received_sends), 1)

    def test_unknown_receipt_notice_once_then_late_success(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.assertEqual(self.poll()["status"], "intent")
        self.wx.assert_not_called()
        self.now += 121
        self.wx.side_effect = wake.NoticeDeliveryUnknown("uncertain")
        self.assertEqual(self.poll()["status"], "unknown")
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("未确认", self.wx.call_args.args[1])
        self.receipt(self.gw.received_sends[0])
        self.wx.side_effect = None
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.wx.call_count, 2)
        self.assertEqual(len(self.gw.received_sends), 1)

    def test_training_first_then_cancel(self):
        self.setup_run(status="running")
        self.assertEqual(self.poll()["reason"], "waiting_for_turn_end")
        self.write(dict(self.turn, status="completed"))
        self.assertTrue(wake.cancel_wake(self.store, self.rid))
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_pending_approval_peer_failure_and_takeover(self):
        self.setup_run()
        with patch.object(self.clients[self.peer], "find_session_by_provider_id", side_effect=OSError):
            self.assertEqual(self.poll()["reason"], "peer_session_state_unverified")
        with patch.object(self.clients[self.entry], "idle_without_approvals", return_value=False):
            self.assertEqual(self.poll()["reason"], "approval_or_activity_pending")
        self.mirror.sessions[self.thread]["effort"] = "medium"
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_quota_conflict_and_local_settings(self):
        self.setup_run()
        with self.store.edit() as state:
            state["tasks"]["other"] = dict(session=dict(provider="codex", provider_id=self.thread), status="ready")
        self.assertEqual(self.poll()["reason"], "quota_recovery_pending")
        self.gw.sessions[self.app]["permission_mode"] = "default"
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_status_read_fault_then_research_cancelled(self):
        self.setup_run()
        def recheck(root, *args):
            if args[0].endswith("status"):
                raise TimeoutError
            return self.read(root, *args)
        self.control.side_effect = recheck
        self.assertEqual(self.poll()["reason"], "read_unavailable")
        self.control.side_effect = lambda root, *args: (
            dict(self.rows[0], request_status="CANCELLED") if args[0].endswith("status") else self.read(root, *args))
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_manual_continuation(self):
        self.setup_run()
        self.write(self.turn, dict(self.turn, turn_id="another", started_at=self.now, finished_at=self.now+1))
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_mirror_is_not_a_foreground_run(self):
        self.setup_run(external=True)
        self.assertEqual(self.poll()["reason"], "foreground_run_unverified")
        self.assertFalse(self.gw.received_sends)

    def test_invalid_identity_and_mixed_provider_are_rejected(self):
        self.setup_run()
        self.rows[0]["target_id"] = "../arbitrary"
        self.assertIsNone(self.poll())
        self.rows[0]["origin"]["provider"] = "antigravity"
        self.assertIsNone(self.poll())
        self.assertIn("antigravity_native_origin_unverified", self.store.read()["wake_poll"]["roots"].values())
        self.assertFalse(self.gw.received_sends)

    def test_official_origin_fork_created_with_stale_peer_run(self):
        self.setup_run(wake.OFFICIAL, shared=True)
        with wake.fork_store(self.store).edit() as state:
            state["wake_runs"] = {"prior-session": dict(started=self.now - 600,
                                                        provider_id=self.thread, run_id="lost")}
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertFalse(self.mirror.received_sends)

    def test_fork_origin_official_created_and_pre_wait_setting_change(self):
        self.setup_run(wake.FORK, shared=True)
        self.assertEqual(self.poll("dry-run")["status"], "ready")
        self.mirror.sessions["prior-session"]["effort"] = "high"
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    def test_preview_catalog_and_live_checks_agree(self):
        self.setup_run(wake.OFFICIAL)
        normal = self.gw.make_client()
        self.addCleanup(normal.close)
        self.assertEqual(normal.resume_catalog_issue(normal.session_state(self.app)).reason,
                         "cloudcli_resume_version_unverified")
        self.gw.models = []
        for mode in ("observe", "dry-run", "auto"):
            self.assertEqual(self.poll(mode)["reason"], "cloudcli_resume_model_unverified")
        self.gw.version = "unexpected"
        self.assertEqual(self.poll("dry-run")["reason"], "cloudcli_resume_version_unverified")
        self.assertFalse(self.gw.received_sends)

    def test_recheck_releases_quota_lock_and_detects_new_run(self):
        import fcntl

        self.setup_run()
        checked = []
        def recheck(root, *args):
            if args[0].endswith("status"):
                with self.store._lock("codex_dispatch.lock", fcntl.LOCK_EX | fcntl.LOCK_NB):
                    with wake.fork_store(self.store).edit() as state:
                        state["wake_runs"][self.app]["run_id"] = "manual-run"
                    checked.append(True)
            return self.read(root, *args)
        self.control.side_effect = recheck
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertTrue(checked)
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ)
    def test_local_auto_diagnosis_option(self):
        from cloudcli_autoresume.config import load
        os.environ.pop(wake.DIAGNOSIS_FLAG, None)
        self.setup_run()
        self.rows[0].update(DIAGNOSIS)
        self.assertEqual(self.poll()["status"], "waiting")
        path = self.root / "settings.json"
        path.write_text('{"wake_diagnosis_enabled":true}')
        self.config = replace(self.config, wake_diagnosis_enabled=load(path).wake_diagnosis_enabled)
        self.assertFalse(wake.WakePoll(self.config, self.store, "resume", Event()).report["diagnosis_enabled"])
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"):
            self.assertEqual(self.poll()["status"], "waiting")
        self.assertFalse(self.gw.received_sends)
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertTrue(self.store.read()["wake_poll"]["diagnosis_enabled"])
        self.assertEqual(len(self.gw.received_sends), 1)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_strict_combinations_and_old_wait(self):
        self.setup_run()
        view = dict(self.rows[0], **DIAGNOSIS)
        self.assertEqual(wake.ready(view), wake.DIAGNOSE)
        for changes in (dict(ready=1), dict(wake_kind=None), dict(wake_kind=wake.CONTINUE),
                        dict(target_status="COMPLETE"), dict(reason=dict(code="RESEARCH_READY"))):
            self.assertIsNone(wake.ready(dict(view, **changes)))
        view.pop("wake_kind")
        self.assertIsNone(wake.ready(view))
        for status in ("INVALIDATED", "CANCELLED", "SUPERSEDED", "INLINE", "UNBOUND"):
            with self.assertRaises(wake.Hold):
                wake.ready(dict(view, request_status=status))
        self.assertIsNone(wake.ready(dict(self.rows[0], wake_kind=wake.DIAGNOSE)))
        self.assertIsNone(wake.ready(dict(self.rows[0], diagnosis_capable=True)))
        self.rows[0].update(ready=False, target_status="SUBMITTED", reason=dict(code="WAITING"))
        self.assertEqual(self.poll()["status"], "waiting")
        self.rows[0].update(DIAGNOSIS)
        self.assertEqual(self.poll()["reason"], "legacy_registration")
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_official_diagnosis_after_settlement_and_unknown_receipt(self):
        self.setup_run(wake.OFFICIAL)
        self.config = replace(self.config, wechat_enabled=True)
        row = self.rows[0]
        row.update(diagnosis_capable=True, target_status="NEEDS_AGENT", ready=False, logs="PRIVATE_TEST")
        for code in (*wake.PENDING, "TARGET_SETTLEMENT_PENDING", "TARGET_DIAGNOSIS_UNVERIFIED"):
            row["reason"] = dict(code=code)
            self.assertEqual(self.poll()["status"], "waiting")
        row.update(DIAGNOSIS)
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"):
            self.assertEqual(self.poll()["status"], "waiting")
        self.assertFalse(self.gw.received_sends)
        self.assertEqual(self.poll("dry-run")["wake_kind"], wake.DIAGNOSE)
        job = self.poll()
        self.assertEqual((job["status"], job["wake_kind"], job["template_version"]), ("intent", wake.DIAGNOSE, 1))
        frame = self.gw.received_sends[0]
        self.assertEqual(frame["options"]["permissionMode"], "acceptEdits")
        self.assertIn("--repair-of", frame["content"])
        self.assertNotIn("PRIVATE_TEST", frame["content"])
        self.assertNotIn("任务已完成", frame["content"])
        self.wx.assert_not_called()
        self.now += 121
        row.update(request_status="SUPERSEDED", wake_kind=wake.CONTINUE)
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"):
            self.receipt(dict(frame, content=wake.message(job["registration"])))
            self.assertEqual(self.poll()["status"], "unknown")
            self.poll()
            self.wx.assert_called_once()
            self.assertIn("未确认", self.wx.call_args.args[1])
            self.assertIn("异常诊断", self.wx.call_args.args[1])
            self.receipt(frame)
            self.assertEqual(self.poll()["status"], "confirmed")
        self.assertIn("开始异常诊断", self.wx.call_args.args[1])
        self.assertEqual(len(self.gw.received_sends), 1)
        self.assertFalse(self.mirror.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_diagnosis_peer_takeover_during_wait_is_final_and_silent(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(DIAGNOSIS)
        self.rows[0].update(ready=False, reason=dict(code="RELEASE_UNCONFIRMED"))
        self.assertEqual(self.poll()["status"], "waiting")
        self.mirror.running[self.thread] = dict(sessionId=self.thread, provider="codex",
                                               startedAt=int(self.now * 1000), lastSeq=0, runId="takeover")
        self.assertEqual(self.poll()["status"], "cancelled")
        self.mirror.running.clear()
        self.rows[0].update(DIAGNOSIS)
        self.now += 121
        self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_cancel_during_idle_check(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(DIAGNOSIS)

        def cancel(app):
            self.rows[0] = dict(self.rows[0], request_status="CANCELLED")
            return True

        with patch.object(self.clients[self.entry], "idle_without_approvals", side_effect=cancel):
            self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)
        self.wx.assert_not_called()

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_missing_session_cancelled_before_notice(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(DIAGNOSIS)
        self.control.side_effect = lambda root, *a: (dict(self.rows[0], request_status="CANCELLED")
            if a[0].endswith("status") else self.read(root, *a))
        client = self.clients[self.entry]
        with patch.object(client, "session_state", side_effect=[client.session_state(self.app), None]):
            self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_session_lost_before_settlement(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(diagnosis_capable=True, target_status="NEEDS_AGENT", ready=False,
                            reason=dict(code="SETTLEMENT_PENDING"))
        with patch.object(self.clients[self.entry], "session_state", return_value=None):
            self.assertEqual(self.poll()["reason"], "web_session_unavailable")
        self.wx.assert_called_once()
        self.assertIn("原会话不可用", self.wx.call_args.args[1])
        self.assertNotIn("科研接续", self.wx.call_args.args[1])
        self.assertNotIn("未能派发", self.wx.call_args.args[1])

    def test_status_outage_neutral_notice(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)

        def unavailable(root, *args):
            if args[0].endswith("status"):
                raise TimeoutError
            return self.read(root, *args)

        self.control.side_effect = unavailable
        self.assertEqual(self.poll()["reason"], "read_unavailable")
        self.now += 121
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("无法核实登记", self.wx.call_args.args[1])
        self.assertFalse(self.gw.received_sends)

    def test_web_session_missing_and_transport_failure(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        with patch.object(self.clients[self.entry], "_open_socket", side_effect=TimeoutError):
            self.assertEqual(self.poll()["reason"], "cloudcli_resume_preflight_unavailable")
            self.now += 121
            self.poll()
        self.wx.assert_called_once()
        self.assertIn("未能派发", self.wx.call_args.args[1])
        with patch.object(self.clients[self.entry], "session_state", return_value=None):
            self.assertEqual(self.poll()["reason"], "web_session_unavailable")
        self.wx.assert_called_once()
        self.assertFalse(self.gw.received_sends)

    def test_unversioned_normal_intent(self):
        self.setup_run()
        self.assertEqual(self.poll()["status"], "intent")
        with self.store.edit() as state:
            job = state["wakes"][self.rid]
            for key in ("wake_kind", "template_version", "diagnosis_capable"):
                del job[key]
        self.receipt(self.gw.received_sends[0])
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_diagnosis_recheck_before_intent(self):
        self.setup_run()
        self.rows[0].update(DIAGNOSIS)
        for changes in (dict(target_status="COMPLETE", wake_kind=wake.CONTINUE, reason=dict(code="RESEARCH_READY")),
                        dict(target_id="different"), dict(ready=False), dict(wake_kind=None),
                        dict(request_status="CANCELLED")):
            self.control.side_effect = lambda root, *a: (dict(self.rows[0], **changes)
                if a[0].endswith("status") else self.read(root, *a))
            self.assertNotIn("sent_at", self.poll())
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_missing_foreground_and_preflight_notice(self):
        self.setup_run(external=True)
        self.rows[0].update(DIAGNOSIS)
        self.config = replace(self.config, wechat_enabled=True)
        self.assertEqual(self.poll()["reason"], "foreground_run_unverified")
        self.wx.assert_not_called()
        self.now += 121
        self.poll()
        self.poll()
        self.wx.assert_called_once()
        self.assertIn("未能派发", self.wx.call_args.args[1])
        self.assertIn("external-colab-wake-status", self.wx.call_args.args[1])
        self.assertNotIn("已完成", self.wx.call_args.args[1])
        self.assertFalse(self.gw.received_sends)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_diagnosis_isolated_only(self):
        self.setup_run()
        self.rows[0].update(DIAGNOSIS)
        self.config = replace(self.config, resume_session_ids=[self.app], wechat_enabled=True)
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll("resume")["status"], "confirmed")
        body = self.gw.received_sends[0]["content"]
        self.assertIn("DIAGNOSIS_TEST_OK", body)
        self.assertNotIn("--repair-of", body)
        self.poll()
        self.wx.assert_not_called()

    @unittest.skipUnless(CONTROL.is_file(), "requires AutoResearch fixture")
    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    @patch.object(wake, "CONTROL", CONTROL)
    def test_local_researchctl_diagnosis_then_fresh_registration(self):
        with patch.object(sys, "path", [str(AR / "src"), str(AR / "tests"), *sys.path]):
            from test_colab_wake import WakeTests, ColabLongTaskWatcher
        if not hasattr(WakeTests, "failing_package"):
            self.skipTest("requires diagnosis-capable AutoResearch fixture")
        fixture = WakeTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        root = str(fixture.rx.root)
        self.config = replace(self.config, wake_roots=[root], wechat_enabled=True)
        self.control.side_effect = real_control
        fixture.cli("submit", "topic", "--task-id", "one", "--package-file", fixture.failing_package("one"),
                    "--gpu", "T4")
        view = fixture.register()
        self.setup_run(wake.FORK, view=view)
        self.assertEqual(self.poll()["reason"], "research_waiting")
        ColabLongTaskWatcher(fixture.rx, "topic", "one", **fixture.opts).run()
        self.now = max(time.time() - .5, self.now)
        self.gw.on_chat_send = self.receipt
        first = self.poll()
        self.assertEqual((first["status"], first["wake_kind"]), ("confirmed", wake.DIAGNOSE))
        self.assertEqual(self.gw.received_sends[0]["options"]["permissionMode"], "bypassPermissions")
        parent = self.rid
        # Feed the exact simulated successor to AutoResearch while that turn is still open.
        predecessor, diagnosis = self.turn, self.successor
        self.write(predecessor, dict(diagnosis, status="running"))
        path = next((self.root / "sessions").glob("**/rollout-*.jsonl"))
        fixture.rollout.write_bytes(path.read_bytes())
        fixture.cli("submit", "topic", "--task-id", "fixed", "--package-file", fixture.package("fixed"),
                    "--repair-of", parent, "--root-cause", "fixture-error")
        fresh = fixture.register("fixed")
        self.assertEqual(fresh["origin"]["turn_id"], diagnosis["turn_id"])
        self.assertEqual((fresh["repair_of"], fresh["repair_count"]), (parent, 1))
        self.assertEqual(fixture.status(parent)["request_status"], "SUPERSEDED")
        # A registration alone cannot substitute for fresh frontend observation.
        self.rid = fresh["request_id"]
        self.assertEqual(self.poll()["reason"], "foreground_run_unverified")
        self.setup_run(wake.FORK, view=fresh, successor=diagnosis)
        self.assertEqual(self.poll()["reason"], "research_waiting")
        ColabLongTaskWatcher(fixture.rx, "topic", "fixed", **fixture.opts).run()
        self.assertEqual(self.poll()["wake_kind"], wake.CONTINUE)
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 2)
        self.assertEqual(self.wx.call_count, 2)
        self.assertIn("开始科研接续", self.wx.call_args.args[1])
        self.assertFalse(self.mirror.received_sends)

    @unittest.skipUnless(CONTROL.is_file(), "requires AutoResearch fixture")
    @patch.object(wake, "CONTROL", CONTROL)
    def test_local_researchctl_single_and_groups(self):
        ar = wake.CONTROL.parents[1]
        with patch.object(sys, "path", [str(ar / "src"), str(ar / "tests"), *sys.path]):
            from test_colab_wake import WakeTests, ColabLongTaskWatcher, ColabParallelGroupCoordinator

            fixture = WakeTests()
            self.addCleanup(fixture.doCleanups)
            fixture.setUp()
            root = str(fixture.rx.root)
            self.config = replace(self.config, wake_roots=[root], launch_interval=1)
            self.control.side_effect = real_control
            for i, target in enumerate(("one", "sharded_task", "experiment_group")):
                with self.subTest(target):
                    if i:
                        fixture.turn = fixtures._uuid7_for_unix_ms(int(self.now * 1000), 8)
                        fixture.native()
                        args = (["--package-file", fixture.package("shard"), "--total-items", "2",
                                 "--shard-count", "2"] if i == 1 else
                                ["--member-package-files", fixture.package("m1") + "," + fixture.package("m2")])
                        fixture.cli("group-submit", "topic", "--group-id", target, "--group-mode", target,
                                    "--gpu", "T4", "--max-parallel", "2", "--initial-parallel", "2", *args)
                        watcher = ColabParallelGroupCoordinator
                    else:
                        fixture.submit()
                        watcher = ColabLongTaskWatcher
                    view = fixture.register(target, "group" if i else "task")
                    self.setup_run(wake.FORK, view=view)
                    self.assertEqual(self.poll()["reason"], "research_waiting")
                    watcher(fixture.rx, "topic", target, **fixture.opts).run()
                    self.assertEqual(self.poll("dry-run")["status"], "ready")
                    self.gw.on_chat_send = self.receipt
                    if i == 2:
                        # User got there first. Leave the completed research untouched.
                        self.write(self.turn, dict(self.turn, turn_id="manual", started_at=self.now,
                                                   finished_at=self.now+1))
                        self.assertEqual(self.poll()["status"], "cancelled")
                    else:
                        result = self.poll()
                        self.assertEqual(result["status"], "confirmed", result["reason"])
                    self.assertEqual(len(self.gw.received_sends), min(i + 1, 2))
                    self.assertTrue(fixture.status(self.rid)["ready"])

    def late_receipt(self, entry, diagnosis=False):
        self.setup_run(entry)
        if diagnosis:
            self.rows[0].update(DIAGNOSIS)
        original_send = self.clients[entry].send_resume

        def lost(*args, **kwargs):
            original_send(*args, **kwargs)
            raise TimeoutError

        with patch.object(self.clients[entry], "send_resume", lost):
            self.assertEqual(self.poll()["status"], "unknown")
        self.receipt(self.gw.received_sends[0])
        manual = dict(self.successor, turn_id="manual", user_message="manual")
        third = dict(manual, turn_id="third", started_at=self.now+3, finished_at=self.now+5)
        self.now += 130
        self.write(self.turn, manual, dict(third, user_message=self.successor["user_message"]))
        self.assertEqual(self.poll()["status"], "unknown")
        for changes in (dict(work_started=False), dict(effort="medium"), dict(started_at=self.now-131)):
            self.write(self.turn, dict(self.successor, **changes), third)
            self.assertEqual(self.poll()["status"], "unknown")
        self.write(self.turn, self.successor, third)
        with patch("cloudcli_autoresume.providers.rollout._MAX_TAIL", 1024):
            self.assertEqual(self.poll()["status"], "unknown")
        # A fresh request on the new turn must not be consumed by late reconciliation.
        fresh = dict(self.rows[0], request_id="wake-" + "b"*32, ready=False, reason=dict(code="WAITING"),
                     origin=dict(self.rows[0]["origin"], turn_id=self.successor["turn_id"]),
                     registered_at=datetime.fromtimestamp(self.now-129, UTC).isoformat())
        self.rows = [fresh]
        with patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="0"), \
                patch("cloudcli_autoresume.providers.rollout._FAST_TAIL", 4096):
            self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.store.read()["wakes"][fresh["request_id"]]["status"], "waiting")
        self.assertEqual(len(self.gw.received_sends), 1)

    def test_late_official_completion(self):
        self.late_receipt(wake.OFFICIAL)

    def test_late_fork_completion(self):
        self.late_receipt(wake.FORK)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_late_official_diagnosis(self):
        self.late_receipt(wake.OFFICIAL, True)

    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_late_fork_diagnosis(self):
        self.late_receipt(wake.FORK, True)

    def failed_pending(self):
        self.setup_run()
        self.config = replace(self.config, wechat_enabled=True)
        self.rows[0].update(ready=False, reason=dict(code="SETTLEMENT_PENDING"))
        self.assertEqual(self.poll()["status"], "waiting")
        def offline(root, *args):
            if args[0].endswith("pending"):
                raise TimeoutError
            return self.read(root, *args)
        self.control.side_effect = offline

    def test_pending_fallback_and_recovery(self):
        self.failed_pending()
        self.rows[0].update(ready=True, reason=dict(code="RESEARCH_READY"))
        self.gw.on_chat_send = self.receipt
        self.control.reset_mock()
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(sum(c.args[1].endswith("status") for c in self.control.call_args_list), 2)
        self.control.side_effect = self.read
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)
        self.wx.assert_called_once()

    def test_pending_and_status_unavailable(self):
        self.failed_pending()
        self.poll()
        self.control.side_effect = TimeoutError
        self.poll()
        self.wx.assert_not_called()
        self.now += 121
        self.poll()
        self.poll()
        self.wx.assert_called_once()
        text = self.wx.call_args.args[1]
        self.assertIn("无法核实登记", text)
        for label in ("已完成", "异常诊断", "未能派发", "已确认"):
            self.assertNotIn(label, text)
        self.control.side_effect = self.read
        self.assertEqual(self.poll()["reason"], "research_waiting")
        self.assertFalse(self.gw.received_sends)

    @unittest.skipUnless(wake.DEV_CONTROL.is_file(), "requires sibling AutoResearch-dev")
    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_dev_wake_entry(self):
        ar = wake.DEV_CONTROL.parents[1]
        with patch.object(sys, "path", [str(ar / "src"), str(ar / "tests"), *sys.path]):
            from test_colab_wake import WakeTests, ColabLongTaskWatcher
        fixture = WakeTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        fixture.cli("submit", "topic", "--task-id", "one", "--package-file", fixture.failing_package("one"),
                    "--gpu", "T4")
        self.setup_run(wake.FORK, view=fixture.register())
        ColabLongTaskWatcher(fixture.rx, "topic", "one", **fixture.opts).run()
        self.dev_entry(fixture, wake.DIAGNOSE, "DIAGNOSIS_TEST_OK")

    @unittest.skipUnless(wake.DEV_CONTROL.is_file(), "requires sibling AutoResearch-dev")
    @patch.dict(os.environ, AUTORESEARCH_COLAB_DIAGNOSIS_WAKE="1")
    def test_dev_wake_pause(self):
        ar = wake.DEV_CONTROL.parents[1]
        with patch.object(sys, "path", [str(ar / "src"), str(ar / "tests"), *sys.path]):
            from test_colab_wake import WakeTests, ColabLongTaskWatcher
            from test_colab_lifecycle_and_watcher import ColabLifecycleAndWatcherTests
            from autoresearch import colab_watcher as watcher, colab_wake
        fixture = WakeTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        platform = ColabLifecycleAndWatcherTests()
        self.addCleanup(platform.doCleanups)
        platform.setUp()
        fixture.rx = platform.research
        fixture.store = fixture.rx.store("val-long")
        case = "max-generations"
        vm = platform._make_vm_client(case)
        pkg = platform._build_parity_package_def(case, "runs/" + case)
        pkg["experiment"]["config"]["hold_gen1_after_step"] = 2
        path = fixture.base / (case + ".json")
        path.write_text(json.dumps(pkg))
        fixture.cli("submit", "val-long", "--task-id", case, "--package-file", str(path),
                    "--gpu", "T4", "--max-generations", "1")
        self.setup_run(wake.FORK, view=fixture.cli("wake-register", "val-long", "--task-id", case))
        worker = ColabLongTaskWatcher(fixture.rx, "val-long", case, client_factory=lambda **_: vm,
            drive_auth=platform.drive_mgr, http_request=platform.server.request, wxpush_enabled=False,
            sleep_fn=fixture.opts["sleep_fn"])
        inputs = watcher._finalize_inputs

        def force(tel, *args):
            values = inputs(tel, *args)
            if ((tel.get("progress") or {}).get("global_step") or 0) >= 2:
                values.update(estimated_checkpoint_bytes=62570495, conservative_upload_bps=131072.,
                              bandwidth_source="sustained_slow")
            return values

        with patch.object(watcher, "_finalize_inputs", force):
            worker.run()
        state = fixture.store.replay()
        task = state["colab_tasks"][case]
        gen, = task["generations"]
        self.assertEqual((task["status"], gen["status"], gen["cleanup"], gen["finalize_decision"]["global_step"]),
                         ("PAUSED", "STOPPED_MAX_GENERATIONS", "STOPPED", 2))
        ledger = fixture.rx.store(colab_wake.budget.OWNER)
        events = sorted(ledger.events.glob("*.json"))
        start = next(i for i, event in enumerate(events)
                     if json.loads(event.read_text())["type"] == "colab_budget_finalized")
        self.dev_entry(fixture, wake.ASSESS, "PAUSE_ASSESSMENT_TEST_OK", events[start:])
        self.assertEqual((vm.new_count, len(vm.stops)), (1, 1))
        self.assertEqual(fixture.store.replay(), state)
        self.assertEqual(sorted(ledger.events.glob("*.json")), events)

    def dev_entry(self, fixture, kind, marker, settlement=()):
        from cloudcli_autoresume import __main__ as cli
        ar = wake.DEV_CONTROL.parents[1]
        self.reader_patch.stop()
        config = self.root / "dev.json"
        config.write_text(json.dumps(dict(state_dir=str(self.store.directory), wechat_enabled=False,
            wake_roots=[str(fixture.rx.root)], wake_entries=[wake.FORK], antigravity_enabled=True,
            resume_session_ids=[self.app], codex_auth_file=str(self.root / "auth.json"))))
        args = ["--config", str(config), "run", "--dev-wake", "--once", "--mode"]
        with self.assertLogs(cli.LOG, level="ERROR"):
            self.assertEqual(cli.main(args + ["auto"]), 2)
            with patch.object(cli, "DEV_CONTROL", self.root / "missing"):
                self.assertEqual(cli.main(args + ["resume"]), 2)
        def accept(msg, seq=1):
            self.now = time.time()
            self.receipt(msg)
        self.gw.on_chat_send = accept
        run, responses = subprocess.run, []

        def capture(command, **kwargs):
            result = run(command, **kwargs)
            if "--root" in command:
                responses.append((command, json.loads(result.stdout)["data"]))
            return result

        # Real CLI parser, daemon lock, wake poll and sibling researchctl subprocesses.
        with patch.object(cli, "_client", return_value=self.clients[wake.OFFICIAL]), \
             patch.object(cli, "_binding") as binding, patch.object(cli, "build_fork_codex_binding"), \
             patch.object(subprocess, "run", side_effect=capture):
            binding.return_value.check_instance.return_value = ("unchecked", None)
            if settlement:
                # Expose a prefix of the temporary fixture ledger only.
                hidden = [(p, p.with_name(".tmp-" + p.name)) for p in settlement]
                try:
                    for src, dst in hidden:
                        src.rename(dst)
                    self.assertEqual(cli.main(args + ["resume"]), 0)
                    (command, pending), = responses
                    self.assertEqual(command[:4], [str(wake.DEV_CONTROL), "--root", str(fixture.rx.root),
                                                   "external-colab-wake-pending"])
                    waiting, = pending["requests"]
                    self.assertEqual((waiting["request_id"], waiting["reason"]["code"]), (self.rid, "SETTLEMENT_PENDING"))
                    self.assertIs(waiting["ready"], False)
                    self.assertEqual(self.store.read()["wakes"][self.rid]["status"], "waiting")
                    self.assertFalse(self.gw.received_sends)
                    responses.clear()
                finally:
                    for src, dst in hidden:
                        if dst.exists():
                            dst.rename(src)
            self.assertEqual(cli.main(args + ["resume"]), 0)
        self.assertEqual([(c[0], c[3]) for c, _ in responses], [
            (str(ar / "bin/researchctl"), "external-colab-wake-" + op) for op in ("pending", "status")])
        view = responses[1][1]
        self.assertEqual(responses[0][1]["requests"], [view])
        self.assertEqual(view["request_id"], self.rid)
        self.assertEqual(wake.ready(view), kind)
        if kind == wake.ASSESS:
            self.assertEqual(view["pause_cause"], "MAX_GENERATIONS")
        state = self.store.read()
        self.assertEqual(state["wake_poll"]["control"], str(ar / "bin/researchctl"))
        job = state["wakes"][self.rid]
        self.assertEqual((job["status"], job["wake_kind"], job["template_version"], job["isolated"]),
                         ("confirmed", kind, 1, True))
        frame, = self.gw.received_sends
        self.assertIn(marker, frame["content"])
        self.assertNotIn("external-colab", frame["content"])
        self.assertFalse(self.mirror.received_sends)
        self.assertFalse(self.store.is_daemon_running())
        self.wx.assert_not_called()

    def test_fallback_cancellation_and_supersession(self):
        self.failed_pending()
        second = dict(self.rows[0], request_id="wake-" + "2"*32)
        self.rows.append(second)
        offline = self.control.side_effect
        self.control.side_effect = self.read
        self.poll()
        self.rows[0].update(request_status="CANCELLED")
        second.update(request_status="SUPERSEDED")
        self.control.side_effect = offline
        self.now += 121
        self.assertEqual(self.poll()["status"], "cancelled")
        self.assertEqual(self.store.read()["wakes"][second["request_id"]]["reason"], "research_superseded")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    def test_fallback_manual_takeover_and_transient(self):
        self.failed_pending()
        self.control.side_effect = TimeoutError
        self.poll()
        self.now += 60
        self.control.side_effect = self.read
        self.assertEqual(self.poll()["reason"], "research_waiting")
        self.control.side_effect = TimeoutError
        self.now += 90
        self.poll()
        self.wx.assert_not_called()
        self.now += 121
        self.write(self.turn, dict(self.turn, turn_id="manual", started_at=self.now, finished_at=self.now+1))
        self.assertEqual(self.poll()["status"], "cancelled")
        self.wx.assert_not_called()
        self.assertFalse(self.gw.received_sends)

    def test_fallback_rechecks_latest_before_claim(self):
        self.failed_pending()
        self.rows[0].update(ready=True, reason=dict(code="RESEARCH_READY"))
        def cancel(app):
            self.rows[0] = dict(self.rows[0], request_status="CANCELLED")
            return True
        with patch.object(self.clients[self.entry], "idle_without_approvals", side_effect=cancel):
            self.assertEqual(self.poll()["status"], "cancelled")
        self.assertFalse(self.gw.received_sends)
        self.wx.assert_not_called()

    def test_fallback_bounded_and_other_root_first(self):
        self.failed_pending()
        self.control.side_effect = self.read
        self.rows.extend([dict(self.rows[0], request_id="wake-" + str(i)*32) for i in range(2, 5)])
        self.poll()
        other = str(self.root / "other")
        self.config = replace(self.config, wake_roots=[str(self.root), other])
        healthy = dict(self.rows[0], request_id="wake-" + "a"*32, runtime_root=other,
                       ready=True, reason=dict(code="RESEARCH_READY"))
        calls = []
        def partial(root, *args):
            if root == other:
                return dict(requests=[healthy], unavailable_projects=[]) if args[0].endswith("pending") else healthy
            if args[0].endswith("status"):
                calls.append(args[-1])
            raise TimeoutError
        self.control.side_effect = partial
        def accept(msg, seq=1):
            self.assertFalse(calls)
            self.receipt(msg)
        self.gw.on_chat_send = accept
        self.poll()
        self.assertEqual(len(calls), 2)
        self.assertEqual(self.store.read()["wakes"][healthy["request_id"]]["status"], "confirmed")
        self.poll()
        self.assertEqual(len(set(calls)), 4)
        self.assertEqual(len(self.gw.received_sends), 1)

    def test_dev_wake_continuous_fork_observer(self):
        from cloudcli_autoresume import __main__ as cli
        cfg = replace(self.config, state_dir=str(self.store.directory), resume_session_ids=["TEST"],
                      wake_entries=[wake.FORK, wake.AGY])
        observed = []
        def observe(config, store, once, mode, stop):
            with store.daemon_lock():
                observed.append((store.directory, once, mode, self.store.is_daemon_running()))
                stop.set()
        with patch.object(cli, "_client", return_value=self.clients[wake.OFFICIAL]), \
             patch.object(cli, "_binding") as binding, patch.object(cli, "build_fork_codex_binding"), \
             patch.object(cli, "fork_worker", side_effect=observe), patch.object(cli, "WakePoll"), \
             patch.object(Scheduler, "dispatch_next", side_effect=AssertionError):
            binding.return_value.check_instance.return_value = ("unchecked", None)
            cli._observe(cfg, self.store, False, "resume", dev_wake=True)
        fork = wake.fork_store(self.store)
        self.assertEqual(observed, [(fork.directory, False, "observe", True)])
        self.assertFalse(fork.is_daemon_running() or self.store.is_daemon_running())
