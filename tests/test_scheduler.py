from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cloudcli_autoresume.config import Config, ConfigError, load
from cloudcli_autoresume.notify import deliver_due
from cloudcli_autoresume.providers.base import AccountScope, Decision, Interruption, QuotaSnapshot, QuotaWindow, RunEvent, Session
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.scheduler import Scheduler, cancel_task
from cloudcli_autoresume.state import StateError, StateStore


class FakeProvider:
    def __init__(self, clock):
        self.clock = clock
        self.calls = []
        self.decision = Decision("ready", "fixture_ready")
        self.snapshot_overrides = {}

    def classify_terminal(self, event):
        if event.error_code == "fixture_limit":
            return Interruption("fixture_limit", event.bucket_ids, event.retry_at, confirmed=event.confirmed)
        return None

    def read_quota(self, scope):
        self.calls.append(scope)
        return replace(QuotaSnapshot(scope.provider, scope, self.clock(), "available"), **self.snapshot_overrides)

    def validate_resume(self, session):
        return Decision("ready" if session.settings_verified else "unknown", "fixture_settings_unverified")

    def decide_readiness(self, interruption, snapshot, session, now):
        return self.decision


class SchedulerTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.directory = Path(tmp.name)
        self.store = StateStore(self.directory)
        self.now = 1_800_000_000
        self.config = replace(Config(), retry_base=2, retry_max=4, max_checks=3, max_wait_age=100,
                              reset_buffer=1, notification_delay=0, notification_reset_threshold=3)
        self.current = {}
        self.provider = FakeProvider(lambda: self.now)
        self.scope = AccountScope("test", "local-1", "subscription")
        self.scheduler = self.make_scheduler()

    def make_scheduler(self):
        return Scheduler(StateStore(self.directory), self.config,
                         {"test": self.provider, "other": self.provider},
                         self.current.get, lambda: self.now)

    def event(self, index=1, project=1, scope=None):
        app_id, turn_id = f"app-{index}", f"turn-{index}"
        scope = scope or self.scope
        session = Session(app_id, scope.provider, f"project-{project}", f"项目 {project}", f"/work/p{project}",
                          f"对话 {index}", provider_id=f"native-{index}", model="fixture-model",
                          effort="high", permission_mode="acceptEdits", scope=scope,
                          effective_options={"approval_policy": "never"}, latest_turn_id=turn_id,
                          latest_status="failed", running=False, archived=False, background_active=False,
                          settings_verified=True)
        self.current[app_id] = session
        return RunEvent(session, "failed", self.now, f"run-{index}", turn_id, True,
                        "fixture_limit", ("shared-bucket",), confirmed=True)

    def record(self, *events):
        self.scheduler.record_observations(
            SimpleNamespace(cursors={"boundary": self.now}, events=events, discovery={"projects": 2}),
        )

    def tasks(self):
        return list(self.store.read()["tasks"].values())

    def test_multi_project_shared_query_group_and_restart(self):
        self.record(self.event(1), self.event(2), self.event(3, 2), self.event(3, 2))
        self.scheduler = self.make_scheduler()
        self.scheduler.tick()
        self.assertEqual(len(self.provider.calls), 1)
        self.assertEqual([task["status"] for task in self.tasks()], ["ready"] * 3)
        self.assertEqual(len(self.store.read()["quota_groups"]), 1)
        pending = next(iter(self.store.read()["notification_outbox"].values()))["pending"]
        self.assertEqual(set(pending["kinds"]), {"interrupted", "affected_added"})
        self.assertEqual(self.store.read()["cursors"], {"boundary": self.now})

    def test_auto_starts_at_activation_and_recovers_new_targets_with_original_settings(self):
        self.record(self.event(1))
        self.scheduler.tick()
        self.now += 1
        self.scheduler.start_auto()
        new = []
        for index, effort in enumerate(("high", "medium", "low"), start=2):
            event = self.event(index, index)
            session = replace(event.session, model=f"model-{index}", effort=effort)
            self.current[session.app_id] = session
            new.append(replace(event, session=session))
        self.record(*new)
        self.scheduler = self.make_scheduler()
        self.now += 1
        self.scheduler.start_auto()
        self.scheduler.tick()
        self.assertEqual(self.tasks()[0]["reason"], "before_auto_activation")
        self.assertEqual([row["status"] for row in self.tasks()[1:]], ["ready"] * 3)
        self.assertEqual(self.provider.calls, [self.scope, self.scope])
        self.assertEqual([(row["session"]["model"], row["session"]["effort"]) for row in self.tasks()[1:]],
                         [(event.session.model, event.session.effort) for event in new])
        sent = []
        self.scheduler.dispatch_next(lambda _: True, lambda session, _: sent.append(session) or "accepted")
        self.assertEqual(sent, [new[0].session])
        self.scheduler.confirm_dispatches(lambda *_: "resume_effort_mismatch")
        self.assertEqual(self.tasks()[1]["status"], "needs_attention")
        self.assertEqual(self.tasks()[1]["reason"], "resume_effort_mismatch")

    def test_unknown_identity_incomplete_coverage_and_retry_not_candidates(self):
        e = self.event()
        others = (replace(self.event(2), coverage_complete=False),
                  replace(self.event(3), kind="retrying"),
                  replace(self.event(4), kind="completed"),
                  replace(self.event(5), session=replace(self.event(5).session, provider_id=None)),
                  replace(self.event(6), session=replace(self.event(6).session, settings_verified=False)),
                  replace(self.event(7), confirmed=False),
                  replace(self.event(8), kind="cancelled"))
        self.record(replace(e, session=replace(e.session, scope=None)), *others)
        self.scheduler.tick()
        self.assertEqual([task["status"] for task in self.tasks()], ["observed"] * 5)
        self.assertFalse(self.provider.calls)
        self.assertEqual(self.store.read()["notification_outbox"], {})

    def test_limits_are_rechecked_and_significant_reset_change_is_notified(self):
        self.record(self.event())
        self.provider.decision = Decision("wait", "limited", self.now + 10)
        self.scheduler.tick()
        initial = self.tasks()[0]
        self.assertEqual(initial["next_check_at"], self.now + 11)
        self.now += 9
        self.scheduler.tick()
        self.assertEqual(len(self.provider.calls), 1)
        self.now += 2
        self.provider.decision = Decision("wait", "still_limited", self.now + 6)
        self.scheduler.tick()
        updated = self.tasks()[0]
        self.assertEqual(updated["status"], "waiting_quota")
        self.assertEqual(initial["group_id"], updated["group_id"])
        pending = self.store.read()["notification_outbox"][updated["group_id"]]["pending"]
        self.assertIn("reset_changed", pending["kinds"])
        self.now += 7
        self.provider.decision = Decision("ready", "really_available")
        self.scheduler.tick()
        self.assertEqual(self.tasks()[0]["status"], "ready")

    def test_scope_independent_and_expired_snapshot_is_not_ready(self):
        self.record(self.event(1), self.event(2, scope=AccountScope("test", "local-2", "subscription")),
                    self.event(3, scope=AccountScope("test", "local-1", "api")),
                    self.event(4, scope=AccountScope("other", "local-1", "subscription")))
        self.provider.snapshot_overrides = {"observed_at": self.now - self.config.quota_freshness}
        self.scheduler.tick()
        self.assertEqual(len(set(self.provider.calls)), 4)
        self.assertEqual({task["reason"] for task in self.tasks()}, {"quota_snapshot_stale"})
        self.provider.snapshot_overrides = {"scope": AccountScope("test", "wrong", "subscription")}
        self.now += 2
        self.scheduler.tick()
        self.assertEqual({task["reason"] for task in self.tasks()}, {"quota_scope_unverified"})

    def test_launch_cooldown_is_independent_for_each_provider(self):
        chatgpt = self.event(1)
        other = self.event(2, scope=AccountScope("other", "local-1", "subscription"))
        self.record(chatgpt, other)
        self.scheduler.tick()
        sent = []
        for _ in range(2):
            self.scheduler.dispatch_next(lambda _: True, lambda session, _msg: sent.append(session) or "accepted")
        self.assertEqual(sent, [chatgpt.session, other.session])

    def test_backoff_attempt_budget_and_long_deadline(self):
        self.record(self.event())
        self.provider.decision = Decision("unknown", "quota_unavailable")
        for delta in (0, 2, 4):
            self.now += delta
            self.scheduler.tick()
        final = self.tasks()[0]
        self.assertEqual((final["status"], final["retry_count"]), ("needs_attention", 3))
        second = self.event(2)
        self.record(replace(second, retry_at=self.now + 999))
        self.assertEqual(self.tasks()[1]["next_check_at"], self.now + self.config.waiting_quota_interval)
        self.now += self.config.max_wait_age
        self.scheduler.tick()
        self.assertEqual(self.tasks()[1]["reason"], "retry_deadline_reached")

    def test_cancel_and_settings_or_manual_run_remove_candidates(self):
        a, b, c, d, e = (self.event(index) for index in range(1, 6))
        self.record(a, b, c, d, e)
        self.scheduler.tick()
        self.assertTrue(cancel_task(self.store, self.tasks()[0]["task_id"], self.now))
        self.now += 1
        self.record(replace(b, kind="started", run_id="manual", observed_at=self.now),
                    replace(e, kind="completed", observed_at=self.now))
        for event, change in [(c, {"permission_mode": "default"}), (d, {"project_path": "/another"})]:
            self.current[event.session.app_id] = replace(event.session, **change)
            self.assertIsNone(self.scheduler.simulate(
                next(task["task_id"] for task in self.tasks() if task["session"]["app_id"] == event.session.app_id),
                lambda *_: self.fail("candidate no longer matches"),
            ))
        self.assertEqual([task["status"] for task in self.tasks()], ["cancelled"] + ["superseded"] * 4)

    def test_simulation_claim_and_outcome_are_distinct(self):
        e = self.event()
        self.record(e)
        self.scheduler.tick()
        task_id = self.tasks()[0]["task_id"]
        requests = []

        def sender(session, request_id):
            self.assertEqual(self.tasks()[0]["status"], "dispatching")
            self.assertEqual(session, self.current[e.session.app_id])
            requests.append(request_id)
            return True

        request = self.scheduler.simulate(task_id, sender)
        self.assertEqual(self.tasks()[0]["status"], "accepted")
        self.assertIsNone(self.tasks()[0]["resumed_at"])
        self.assertFalse(self.scheduler.record_simulation(task_id, "wrong", "running"))
        self.assertTrue(self.scheduler.record_simulation(task_id, request, "running"))
        self.record(e)
        self.assertIsNone(self.scheduler.simulate(task_id, sender))
        self.assertEqual(requests, [request])
        self.assertTrue(self.tasks()[0]["simulation"])
        self.assertEqual(self.tasks()[0]["resumed_at"], self.now)
        summaries = []
        with self.store.daemon_lock():
            deliver_due(self.store, summaries.append, self.now, 3, 30, "Asia/Shanghai")
        self.assertIn("模拟通知", summaries[0])
        self.assertIn("已恢复 1 个", summaries[0])

    def test_simulated_process_crash_and_notification_failure(self):
        self.record(self.event())
        self.scheduler.tick()
        task_id = self.tasks()[0]["task_id"]

        def stop_process(*_):
            raise SystemExit(17)

        with self.assertRaises(SystemExit):
            self.scheduler.simulate(task_id, stop_process)
        self.scheduler = self.make_scheduler()
        self.scheduler.recover_simulated_claims()
        self.assertEqual(self.tasks()[0]["reason"], "dispatch_outcome_uncertain")

        with self.store.daemon_lock():
            with patch("builtins.print", side_effect=OSError):
                deliver_due(self.store, print, self.now, 2, 30, "Asia/Shanghai")
        self.assertEqual(self.tasks()[0]["status"], "needs_attention")

    def test_failed_state_write_leaves_observation_for_replay(self):
        with patch.object(self.scheduler.store, "_write", side_effect=StateError("write failed")):
            with self.assertRaises(StateError):
                self.record(self.event())
        self.assertEqual(self.store.read()["cursors"], {})
        self.assertFalse(self.tasks())

    def test_native_send_has_durable_intent_and_confirms_after_restart(self):
        first, second = self.event(1), self.event(2, 2)
        self.record(first, second)
        self.scheduler.tick()
        sends = []

        def send(session, message):
            sends.append((session.app_id, message))
            task = self.tasks()[0]
            self.assertEqual(task["status"], "dispatching")
            self.assertIn(task["dispatch"]["request_id"], message)
            return "accepted"

        request = self.scheduler.dispatch_next(lambda _: True, send)
        self.assertIsNotNone(request)
        self.assertEqual([task["status"] for task in self.tasks()], ["accepted", "waiting_quota"])
        self.assertEqual(len(self.provider.calls), 1)
        self.scheduler = self.make_scheduler()
        self.scheduler.recover_simulated_claims()
        self.scheduler.confirm_dispatches(lambda *_: None)
        self.assertEqual(self.tasks()[0]["status"], "accepted")
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, send))
        self.scheduler.confirm_dispatches(lambda session, at, message: at if sends == [(session.app_id, message)] else None)
        self.assertEqual(self.tasks()[0]["status"], "resumed")
        self.record(first)
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, send))
        self.now += self.config.launch_interval
        self.provider.decision = Decision("wait", "still_limited", self.now + 10)
        self.scheduler.tick()
        self.assertEqual(len(self.provider.calls), 2)
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, send))
        self.assertEqual(len(sends), 1)

    def test_ambiguous_native_send_never_retries_and_conflict_never_interrupts(self):
        a, b = self.event(1), self.event(2)
        self.config = replace(self.config, confirmation_timeout=3, launch_interval=2)
        self.scheduler = self.make_scheduler()
        self.record(a, b)
        self.scheduler.tick()
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: False, lambda *_: self.fail("target outside scope")))
        self.scheduler.dispatch_next(lambda s: s.app_id == a.session.app_id, lambda *_: "ambiguous")
        self.now += 4
        self.scheduler = self.make_scheduler()
        self.scheduler.confirm_dispatches(lambda *_: None)
        self.assertEqual(self.tasks()[0]["status"], "needs_attention")
        self.record(a)
        self.scheduler.tick()
        self.assertIsNone(self.scheduler.dispatch_next(
            lambda s: s.app_id == a.session.app_id, lambda *_: self.fail("retry of ambiguous send"),
        ))
        self.scheduler.dispatch_next(lambda s: s.app_id == b.session.app_id, lambda *_: "conflict")
        self.assertEqual(self.tasks()[1]["reason"], "native_session_busy")
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, lambda *_: self.fail("retry after conflict")))

    def test_codex_wait_restart_candidate_and_confirmed_simulation(self):
        event = self.event(scope=AccountScope("codex", "fixture-account", "chatgpt"))
        original = replace(event.session, effective_options={
            "sandbox_mode": "workspace-write", "approval_policy": "never",
        })
        self.current[original.app_id] = original
        self.config = replace(self.config, idle_quota_interval=5)
        primary = QuotaWindow("codex", "primary", "five_hour", 300, 100, resets_at=self.now + 3)
        weekly = QuotaWindow("codex", "secondary", "weekly", 10080, 100, resets_at=self.now + 9)
        windows = (primary, weekly)

        def read(scope):
            return QuotaSnapshot("codex", scope, self.now, "available", windows, "fixture")

        codex = CodexAdapter(probe=read)

        def reload():
            return Scheduler(StateStore(self.directory), self.config, {"codex": codex},
                             self.current.get, lambda: self.now)

        self.scheduler = reload()
        self.record(replace(event, session=original, error_code="usageLimitExceeded", bucket_ids=("codex",)))
        self.scheduler.tick()
        self.assertEqual(self.tasks()[0]["resets_at"], self.now + 9)
        self.assertEqual({w["kind"] for w in self.tasks()[0]["blocking_windows"]}, {"five_hour", "weekly"})
        self.now += 5
        windows = (replace(primary, used_percent=10, resets_at=self.now + 20), weekly)
        self.scheduler = reload()
        self.scheduler.tick()
        self.assertEqual(self.tasks()[0]["status"], "waiting_quota")
        self.now += 5
        windows = (windows[0], replace(weekly, used_percent=20, resets_at=self.now + 80))
        self.scheduler.tick()
        first = self.tasks()[0]
        self.assertEqual(first["status"], "ready")
        next_run = self.event(2, 2, original.scope)
        self.record(replace(next_run, session=replace(original, app_id=next_run.session.app_id,
                             latest_turn_id=next_run.turn_id), error_code="usageLimitExceeded",
                             bucket_ids=("codex",)))
        self.assertNotEqual(first["group_id"], self.tasks()[1]["group_id"])
        request_id = self.scheduler.simulate(first["task_id"], lambda session, _: session == original)
        self.assertIsNotNone(request_id)
        self.assertEqual(self.tasks()[0]["status"], "accepted")
        self.scheduler.record_simulation(first["task_id"], request_id, "running")
        self.assertEqual(self.tasks()[0]["status"], "resumed")

    def early_reset_fixture(self, count=1, *, five_hour=100, weekly=100):
        self.calls = []
        self.config = replace(self.config, max_wait_age=8 * 86400)
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, five_hour, resets_at=self.now + 5 * 3600),
            QuotaWindow("codex", "secondary", "weekly", 10080, weekly, resets_at=self.now + 7 * 86400),
        )
        scope = AccountScope("codex", "fixture-account", "chatgpt")

        def read(scope):
            self.calls.append(self.now)
            return QuotaSnapshot("codex", scope, self.now, "available", self.windows, "fixture")

        self.scheduler = Scheduler(self.store, self.config, {"codex": CodexAdapter(probe=read)},
                                   self.current.get, lambda: self.now)
        old_reset = max(window.resets_at for window in self.windows if window.used_percent == 100)
        events = []
        for index in range(1, count + 1):
            event = self.event(index, index, scope)
            session = replace(event.session, effective_options={
                "sandbox_mode": "workspace-write", "approval_policy": "never",
            })
            self.current[session.app_id] = session
            events.append(replace(event, session=session, retry_at=old_reset,
                                  error_code="usageLimitExceeded", bucket_ids=("codex",)))
        self.record(*events)
        return old_reset

    def test_five_hour_card_event_wakes_all_tasks_and_keeps_launch_spacing(self):
        old_reset = self.early_reset_fixture(2, weekly=20)
        first_check = self.now + 60
        self.assertEqual(self.scheduler.next_quota_check("codex"), first_check)
        self.now += 10
        new_reset = old_reset + 10
        self.windows = (replace(self.windows[0], used_percent=0, resets_at=new_reset), self.windows[1])
        self.scheduler.tick(quota_changed="codex")
        self.assertEqual(self.calls, [self.now])
        self.assertEqual([task["status"] for task in self.tasks()], ["ready", "ready"])
        self.assertTrue(all(task["resets_at"] is None for task in self.tasks()))

        sent = []
        def send(session, _message):
            sent.append(session.app_id)
            return "accepted"

        self.scheduler.dispatch_next(lambda _: True, send)
        snapshot = next(iter(self.store.read()["snapshots"].values()))
        self.assertEqual(snapshot["windows"][0]["resets_at"], new_reset)
        self.assertTrue(snapshot["recheck_after_dispatch"])
        self.scheduler.tick(quota_changed="codex")
        self.scheduler.dispatch_next(lambda _: True, send)
        self.assertEqual(sent, ["app-1"])
        self.now += self.config.launch_interval
        self.scheduler.tick(quota_changed="codex")
        self.scheduler.dispatch_next(lambda _: True, send)
        self.assertEqual(sent, ["app-1", "app-2"])
        self.assertLess(self.now, old_reset)

    def test_lost_events_and_lagging_snapshot_wait_for_every_window(self):
        old_reset = self.early_reset_fixture()
        self.now += 1
        self.scheduler.tick(quota_changed="codex")
        self.assertEqual(self.calls, [self.now])
        self.assertEqual(self.tasks()[0]["status"], "waiting_quota")
        # Some backends continue to report the old limits just after the event.
        # A partial reset at the first fallback poll must also stay queued.
        self.windows = (replace(self.windows[0], used_percent=0), self.windows[1])
        self.now += 59
        self.scheduler.tick()
        self.assertEqual(len(self.calls), 1)
        self.now += 1
        self.scheduler.tick()
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.tasks()[0]["status"], "waiting_quota")
        self.assertEqual([w["kind"] for w in self.tasks()[0]["blocking_windows"]], ["weekly"])
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, lambda *_: self.fail("weekly is blocked")))
        self.windows = (self.windows[0], replace(self.windows[1], used_percent=25, resets_at=old_reset + 61))
        self.now += 60
        self.scheduler.tick()
        self.assertEqual(len(self.calls), 3)
        self.assertLess(self.now, old_reset)
        self.assertEqual(self.tasks()[0]["status"], "ready")
        snapshot = next(iter(self.store.read()["snapshots"].values()))
        self.assertEqual(snapshot["windows"][1]["resets_at"], old_reset + 61)

    def test_codex_bypass_and_dec7_modes_survive_restart_disconnect_and_block_downgrade(self):
        scope = AccountScope("codex", "local-acct", "chatgpt")
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100, resets_at=self.now + 30),
            QuotaWindow("codex", "secondary", "weekly", 10080, 40, resets_at=self.now + 7200),
        )
        codex_adapter = CodexAdapter(probe=lambda _: QuotaSnapshot("codex", scope, self.now, "available", self.windows))
        self.scheduler = Scheduler(
            StateStore(self.directory), self.config, {"codex": codex_adapter}, self.current.get, lambda: self.now,
        )
        bypass_opts = {
            "sandbox_policy": {"type": "danger-full-access"},
            "approval_policy": "never",
            "approvals_reviewer": "user",
            "permission_profile": {"type": "disabled"},
            "file_system_sandbox_policy": None,
            "collaboration_mode": "default",
            "realtime_active": False,
            "cyber_access_program": "standard",
            "disabled_plugin_ids": [],
        }
        ev = self.event(1, 1, scope)
        bypass_session = replace(
            ev.session, model="gpt-6.2-sol", effort="xhigh",
            permission_mode="bypassPermissions", effective_options=bypass_opts,
        )
        self.current[bypass_session.app_id] = bypass_session
        self.record(replace(
            ev, session=bypass_session, error_code="usageLimitExceeded",
            bucket_ids=("codex",), retry_at=self.now + 30,
        ))
        self.assertEqual(self.tasks()[0]["status"], "waiting_quota")
        initial_notices = []
        deliver_due(self.store, initial_notices.append, self.now, 2, 10, "Asia/Shanghai")
        self.assertEqual(len(initial_notices), 1)
        self.assertIn("当前阶段：额度中断｜已进入等待队列", initial_notices[0])

        # Restart sidecar while still waiting.
        self.now += 15
        self.scheduler = Scheduler(
            StateStore(self.directory), self.config, {"codex": codex_adapter}, self.current.get, lambda: self.now,
        )
        self.scheduler.tick()
        self.assertEqual(self.tasks()[0]["status"], "waiting_quota")

        # Both windows recover -> ready + quota_recovered notice queued.
        self.now += 20
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 40, resets_at=self.now + 6950),
        )
        self.scheduler.tick()
        task = self.tasks()[0]
        self.assertEqual(task["status"], "ready")
        outbox = self.store.read()["notification_outbox"][task["group_id"]]["pending"]["kinds"]
        self.assertIn("quota_recovered", outbox)

        # Disconnect after send (`ambiguous`) never double-sends across restart and confirms once native work begins.
        send_calls = []
        def disconnected_send(sess, msg):
            send_calls.append((sess.permission_mode, msg))
            raise ConnectionError("socket dropped after send")

        req_id = self.scheduler.dispatch_next(lambda _: True, disconnected_send)
        self.assertIsNotNone(req_id)
        self.assertEqual(len(send_calls), 1)
        self.assertEqual(send_calls[0][0], "bypassPermissions")
        self.assertEqual(self.tasks()[0]["status"], "dispatching")

        # Restart after ambiguous disconnect: dispatch_next must NOT send a second time!
        self.scheduler = Scheduler(
            StateStore(self.directory), self.config, {"codex": codex_adapter}, self.current.get, lambda: self.now,
        )
        self.assertIsNone(self.scheduler.dispatch_next(lambda _: True, disconnected_send))
        self.assertEqual(len(send_calls), 1)
        self.scheduler.confirm_dispatches(lambda orig, claimed_at, _msg: claimed_at + 0.5 if orig.permission_mode == "bypassPermissions" else "mismatch")
        self.assertEqual(self.tasks()[0]["status"], "resumed")
        self.assertEqual(self.tasks()[0]["reason"], "native_run_confirmed")

        # Second session: revoking bypassPermissions during waiting moves to needs_attention without downgrading.
        ev2 = self.event(2, 1, scope)
        bypass_session_2 = replace(
            ev2.session, model="gpt-6.2-sol", effort="xhigh",
            permission_mode="bypassPermissions", effective_options=bypass_opts,
        )
        self.current[bypass_session_2.app_id] = bypass_session_2
        self.record(replace(
            ev2, session=bypass_session_2, error_code="usageLimitExceeded",
            bucket_ids=("codex",), retry_at=self.now + 20,
        ))
        self.current[bypass_session_2.app_id] = replace(bypass_session_2, permission_mode="acceptEdits")
        self.now += 25
        self.scheduler.tick()
        task2 = next(t for t in self.tasks() if t["session"]["app_id"] == bypass_session_2.app_id)
        self.assertEqual(task2["status"], "needs_attention")
        self.assertEqual(task2["reason"], "original_permission_mode_changed")
        self.assertEqual(task2["failure_stage"], "resume_failed")


class ConfigTests(unittest.TestCase):
    def test_rejects_live_and_secret_config_and_accepts_example(self):
        self.assertEqual(load(Path("config.example.json")).mode, "observe")
        with TemporaryDirectory() as tmp:
            file = Path(tmp) / "config.json"
            for config in ['{"mode":"live"}', '{"cloudcli_token":"sample"}', '{"cloudcli_url":"http://outside.test"}']:
                with self.subTest(config=config):
                    file.write_text(config)
                    with self.assertRaises(ConfigError):
                        load(file)
