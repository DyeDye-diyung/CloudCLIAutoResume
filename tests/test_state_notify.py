import os
from pathlib import Path
import select
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from cloudcli_autoresume.notify import NoticeDeliveryUnknown, deliver_due, queue_notice
from cloudcli_autoresume.state import StateError, StateStore


class StateTests(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.store = StateStore(Path(directory) / "private" / "state")

    def test_changes_persist_in_private_state_and_noop_skips_write(self):
        with self.store.edit():
            pass
        self.assertFalse(self.store.path.exists())
        with self.store.edit() as state:
            state["tasks"]["test"] = {"status": "waiting_quota"}
        self.assertEqual(
            StateStore(self.store.directory).read()["tasks"]["test"]["status"],
            "waiting_quota",
        )
        for path in (self.store.directory, self.store.directory.parent):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700)
        for path in (self.store.path, self.store.directory / "state.lock"):
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o600)
        with patch.object(self.store, "_write") as write:
            with self.store.edit():
                pass
            write.assert_not_called()
        with self.assertRaises(StateError):
            with self.store.edit() as state:
                state["schema_version"] = True

    def test_corrupt_state_is_rejected(self):
        self.store.read()
        for contents in ("{", "[]", '{"schema_version":2}', '{"schema_version":1,"cursors":[]}'):
            with self.subTest(contents=contents):
                self.store.path.write_text(contents, encoding="utf-8")
                with self.assertRaises(StateError):
                    self.store.read()
                with self.assertRaises(StateError):
                    with self.store.edit():
                        self.fail("corrupt state entered a write transaction")

    def test_rejected_replace_leaves_previous_state(self):
        with self.store.edit() as state:
            state["tasks"]["first"] = {}
        with patch("cloudcli_autoresume.state.os.replace", side_effect=PermissionError):
            with self.assertRaises(StateError):
                with self.store.edit() as state:
                    state["tasks"]["second"] = {}
        self.assertEqual(self.store.read()["tasks"], {"first": {}})
        self.assertEqual(list(self.store.directory.glob(".state-*")), [])

    def test_daemon_lock_and_state_transactions_across_processes(self):
        child = """
from pathlib import Path
import sys
from cloudcli_autoresume.state import StateError, StateStore

store = StateStore(Path(sys.argv[1]))
try:
    with store.daemon_lock():
        raise AssertionError("second daemon acquired the lock")
except StateError:
    pass
print("daemon blocked", flush=True)
with store.edit() as state:
    state["tasks"]["test"]["status"] = "cancelled"
"""
        package_root = str(Path(__file__).resolve().parents[1])
        environment = {**os.environ, "PYTHONPATH": package_root}
        with self.store.daemon_lock():
            with subprocess.Popen(
                [sys.executable, "-B", "-c", child, str(self.store.directory)],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=environment,
            ) as process:
                with self.store.edit() as state:
                    state["tasks"]["test"] = {"status": "waiting_quota"}
                    ready, _, _ = select.select([process.stdout], [], [], 5)
                    if not ready:
                        process.kill()
                        self.fail("second daemon did not fail promptly")
                    self.assertEqual(process.stdout.readline().strip(), "daemon blocked")
                _, errors = process.communicate(timeout=5)
                self.assertEqual(process.returncode, 0, errors)
        self.assertEqual(self.store.read()["tasks"]["test"]["status"], "cancelled")
        with StateStore(self.store.directory).daemon_lock():
            pass


class NotificationTests(unittest.TestCase):
    now = 1796144400  # 2026-12-01 17:00 UTC

    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.store = StateStore(Path(directory))
        self.enterContext(self.store.daemon_lock())

    def _deliver(self, sink, delta=0, attempts=2):
        return deliver_due(self.store, sink, self.now + delta, attempts, 10, "Asia/Shanghai")

    def _queue(self, kind="interrupted", delta=0, delay=0):
        with self.store.edit() as state:
            queue_notice(state, "week", kind, self.now + delta, delay)

    def _group(self):
        return self.store.read()["notification_outbox"]["week"]

    def test_merge_and_complete_beijing_summary(self):
        with self.store.edit() as state:
            for number, status in enumerate(("resumed", "needs_attention", "waiting_quota")):
                state["tasks"][str(number)] = {
                    "group_id": "week",
                    "status": status,
                    "session": {
                        "provider": "codex",
                        "model": "example-model",
                        "project_name": f"项目 {number}",
                        "title": f"会话 {number}",
                    },
                    "interruption": {"kind": "rolling_usage", "bucket_ids": ["weekly", "primary"]},
                    "interrupted_at": self.now + number,
                    "resets_at": self.now + 7 * 3600 if number != 2 else None,
                    "resumed_at": self.now + 8 * 3600 if number == 0 else None,
                    "reason": "session_changed" if number == 1 else None,
                }
        self._queue(delay=5)
        self._queue("affected_added", delta=1, delay=5)
        self._queue("reset_changed", delta=2, delay=5)
        self._queue("resumed", delta=3, delay=5)
        self._queue("needs_attention", delta=4, delay=5)
        self._queue("needs_attention", delta=4, delay=5)
        messages = []
        self.assertEqual(self._deliver(messages.append, delta=4), 0)
        self.assertEqual(self._deliver(messages.append, delta=5), 1)
        self.assertEqual(self._deliver(messages.append, delta=20), 0)
        self.assertEqual(len(messages), 1)
        for part in (
            "额度中断、新增受影响任务、预计刷新时间变更、已确认恢复、需要人工处理",
            "Provider：codex",
            "模型：example-model",
            "额度类型：rolling_usage",
            "额度桶：primary、weekly",
            "首次中断：2026-12-02 01:00:00 北京时间（2026-12-01 17:00:00 UTC）",
            "末次中断：2026-12-02 01:00:02 北京时间",
            "预计刷新：2026-12-02 08:00:00 北京时间",
            "部分任务未知",
            "等待 1 个，已恢复 1 个，需人工处理 1 个，共 3 个",
            "项目 0 / 会话 0｜已恢复｜恢复于 2026-12-02 09:00:00 北京时间",
            "项目 1 / 会话 1｜需要人工处理｜原因 session_changed",
            "项目 2 / 会话 2｜等待额度",
        ):
            self.assertIn(part, messages[0])
        self.assertEqual(self._group()["last"]["status"], "sent")

    def test_retry_is_bounded_and_sends_outside_the_transaction(self):
        self._queue()

        def fail(_message):
            self._queue("affected_added", delta=100)
            raise RuntimeError("mock sink unavailable")

        self.assertEqual(self._deliver(fail), 0)
        delivery = self._group()["delivery"]
        self.assertEqual(delivery["status"], "retry")
        self.assertEqual(delivery["attempts"], 1)
        self.assertEqual(delivery["due_at"], self.now + 10)
        self.store = StateStore(self.store.directory)
        self.assertEqual(self._deliver(fail, delta=9), 0)
        self.assertEqual(self._deliver(fail, delta=10), 0)
        self.assertEqual(self._group()["last"]["status"], "failed")
        self.assertEqual(self._group()["last"]["attempts"], 2)
        self.assertEqual(self._group()["pending"]["kinds"], ["affected_added"])
        messages = []
        self.assertEqual(self._deliver(messages.append, delta=100), 1)
        self.assertIn("新增受影响任务", messages[0])

    def test_crash_or_ambiguous_outcome_does_not_resend(self):
        def crash(_message):
            raise KeyboardInterrupt

        self._queue()
        with self.assertRaises(KeyboardInterrupt):
            self._deliver(crash)
        self.assertEqual(self._group()["delivery"]["status"], "sending")
        self.store = StateStore(self.store.directory)
        messages = []
        self.assertEqual(self._deliver(messages.append, delta=20), 0)
        self.assertEqual(messages, [])
        self.assertEqual(self._group()["last"]["status"], "uncertain")

        def ambiguous(_message):
            raise NoticeDeliveryUnknown

        self._queue()
        self.assertEqual(self._deliver(ambiguous), 0)
        self.assertEqual(self._group()["last"]["status"], "uncertain")
        self.assertEqual(self._group()["last"]["attempts"], 1)

    def test_claim_must_persist_before_sending(self):
        self._queue()
        messages = []
        with patch("cloudcli_autoresume.state.os.replace", side_effect=PermissionError):
            with self.assertRaises(StateError):
                self._deliver(messages.append)
        self.assertEqual(messages, [])
        self.assertIn("pending", self._group())

    def test_six_distinct_lifecycle_stages_in_notifications(self):
        stages = [
            ("waiting_quota", None, None, "interrupted", "当前阶段：额度中断｜已进入等待队列", "已进入等待队列"),
            ("needs_attention", "pre_queue", None, "needs_attention", "当前阶段：额度中断｜未入队，需要人工处理", "需要人工处理（未入队）"),
            ("ready", None, None, "quota_recovered", "当前阶段：额度恢复｜准备自动续跑", "额度恢复待派发"),
            ("resumed", None, {"request_id": "a" * 32}, "resumed", "当前阶段：额度恢复｜自动续跑成功", "自动续跑成功"),
            ("needs_attention", "resume_failed", {"request_id": "b" * 32}, "resume_failed", "当前阶段：恢复失败｜需要人工处理", "恢复失败（需人工处理）"),
        ]
        for idx, (status, failure_stage, dispatch, kind, expected_stage, expected_task_tag) in enumerate(stages):
            group = f"stage-{idx}"
            with self.store.edit() as state:
                state["tasks"][group] = {
                    "group_id": group,
                    "status": status,
                    "failure_stage": failure_stage,
                    "dispatch": dispatch,
                    "session": {
                        "provider": "codex",
                        "model": "gpt-6.2-sol",
                        "permission_mode": "bypassPermissions",
                        "project_name": "隔离项目",
                        "title": f"会话 {idx}",
                    },
                    "interruption": {"kind": "rolling_usage", "bucket_ids": ["codex"]},
                    "interrupted_at": self.now,
                    "resets_at": self.now + 3600 if status == "waiting_quota" else None,
                    "resumed_at": self.now + 3700 if status == "resumed" else None,
                    "reason": "dispatch_outcome_uncertain" if status == "needs_attention" else "quota_interruption_confirmed",
                }
                queue_notice(state, group, kind, self.now, 0)
            sent = []
            self.assertEqual(self._deliver(sent.append, delta=0), 1)
            self.assertIn(expected_stage, sent[0])
            self.assertIn(expected_task_tag, sent[0])
            self.assertIn("权限 bypassPermissions", sent[0])
