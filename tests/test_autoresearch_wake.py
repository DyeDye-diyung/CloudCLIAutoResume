"""No live endpoints, credentials, training, or notifications."""
from dataclasses import replace
from datetime import datetime, UTC
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import patch

import test_fork_codex_e2e as fixtures
from cloudcli_autoresume import autoresearch_wake as wake
from cloudcli_autoresume.antigravity import capture_peer_codex_baseline
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.providers.base import AccountScope, QuotaSnapshot, QuotaWindow
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.providers.recovery import CodexRecovery
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore


real_control = wake.read_control


class WakeTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = StateStore(self.root / "state")
        self.config = Config(wake_entries=[wake.OFFICIAL, wake.FORK], wake_roots=[tmp.name],
                             wechat_enabled=False, antigravity_enabled=True)
        self.gateways, self.clients, self.pairs = {}, {}, {}
        self.scope = AccountScope("codex", "fixture", "chatgpt")
        self.now = time.time()
        self.thread = fixtures._uuid7_for_unix_ms(int(self.now * 1000), 1)
        self.blocked = False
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
            binding = fixtures._FakeBinding(self.scope)
            binding.instance_status = lambda: "verified"
            recovery = CodexRecovery(client, self.root / "auth.json", binding, allowed_origins=(origin,))
            self.pairs[entry] = recovery, CodexAdapter(probe=self.quota)
        self.enterContext(patch.object(wake, "_connections", return_value=self.pairs))
        self.control = self.enterContext(patch.object(wake, "read_control", side_effect=self.read))

    def read(self, root, *args):
        if args[0].endswith("pending"):
            return dict(requests=self.rows, unavailable_projects=[])
        return next(row for row in self.rows if row["request_id"] == args[-1])

    def quota(self, scope):
        windows = (QuotaWindow("codex", "primary", "five_hour", 300, 100 if self.blocked else 10,
                               resets_at=self.now + 18000),
                   QuotaWindow("codex", "secondary", "weekly", 10080, 25, resets_at=self.now + 360000))
        return QuotaSnapshot("codex", scope, self.now, "available", windows)

    def setup_run(self, entry=wake.FORK, *, external=False, status="completed", view=None, shared=False):
        self.entry = entry
        self.peer = wake.OFFICIAL if entry == wake.FORK else wake.FORK
        self.app = "test-" + entry
        self.gw = self.gateways[entry]
        self.mirror = self.gateways[self.peer]
        self.permission = "acceptEdits" if entry == wake.OFFICIAL else "bypassPermissions"
        self.origin = wake.OFFICIAL_CODEX_ORIGIN if entry == wake.OFFICIAL else wake.FORK_CODEX_ORIGIN
        if shared:
            self.origin = wake.FORK_CODEX_ORIGIN if entry == wake.OFFICIAL else wake.OFFICIAL_CODEX_ORIGIN
            self.pairs[entry][0].peer_origins_provider = lambda: (self.origin,)
        if view:
            self.thread = view["origin"]["native_thread_id"]
            self.now = datetime.fromisoformat(view["registered_at"]).timestamp() + 1
        stamp = int((self.now - 3) * 1000)
        turn_id = view["origin"]["turn_id"] if view else fixtures._uuid7_for_unix_ms(stamp, 2)
        self.turn = dict(turn_id=turn_id, started_at=stamp / 1000 + .1, status=status,
                         permission_mode=self.permission, finished_at=self.now - .2, five_hour_pct=10)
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
                 aborted=False, success=True, exitCode=0, streamEpoch=self.gw.stream_epoch)]
        store = self.store if entry == wake.OFFICIAL else wake.fork_store(self.store)
        client = self.clients[entry]
        cursors = dict(version=1, baseline_ms=stamp - 1000, runs={}, origin=client._base_url, user_id=1)
        client.close()
        with patch("cloudcli_autoresume.cloudcli.time.time", return_value=self.now):
            batch = client.poll(cursors)
        Scheduler(store, self.config, {}, None, peer_baseline_capture=lambda session:
                  capture_peer_codex_baseline(lambda: self.clients[self.peer], session)).record_observations(batch)
        self.gw.running.clear()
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
        self.write(self.turn, successor)

    def poll(self, mode="auto"):
        wake.WakePoll(self.config, self.store, mode, Event(), clock=lambda: self.now).run()
        state = self.store.read()
        self.assertFalse(state["notification_outbox"])
        self.assertFalse(wake.fork_store(self.store).read()["notification_outbox"])
        self.assertNotIn("请按原运行根", json.dumps(state, ensure_ascii=False))
        if mode in ("dry-run", "observe"):
            return state["wake_poll"]["preview"][self.rid]
        return state.get("wakes", {}).get(self.rid)

    def test_official_dry_run_quota_restart_and_confirm(self):
        self.setup_run(wake.OFFICIAL)
        for mode in ("observe", "dry-run"):
            self.assertEqual(self.poll(mode)["status"], "ready")
            self.assertNotIn("wakes", self.store.read())
        self.blocked = True
        self.assertEqual(self.poll()["reason"], "quota_window_blocked")
        self.assertFalse(self.gw.received_sends)
        self.blocked = False
        self.gw.on_chat_send = self.receipt
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(self.poll()["status"], "confirmed")
        self.assertEqual(len(self.gw.received_sends), 1)
        msg = self.gw.received_sends[0]
        self.assertEqual(msg["options"], dict(model="gpt-6.3-astra", effort="high", permissionMode=self.permission))
        self.assertIn(self.rid, msg["content"])
        self.assertNotIn("额度", msg["content"])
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

    def test_invalid_identity_and_antigravity_are_manual(self):
        self.setup_run()
        self.rows[0]["target_id"] = "../arbitrary"
        self.assertIsNone(self.poll())
        self.rows[0]["origin"]["provider"] = "antigravity"
        self.assertIsNone(self.poll())
        self.assertIn("antigravity_native_origin_unavailable", self.store.read()["wake_poll"]["roots"].values())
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

    @unittest.skipUnless(wake.CONTROL.is_file(), "requires adjacent AutoResearch fixture")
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
