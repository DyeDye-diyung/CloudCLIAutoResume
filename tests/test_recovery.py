from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import unittest

from cloudcli_autoresume.cloudcli import ObservationBatch
from cloudcli_autoresume.providers.base import AccountScope, RunEvent, Session
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.providers.recovery import CodexRecovery
from cloudcli_autoresume.providers.rollout import TurnEvidence


class RecoveryEvidenceTest(unittest.TestCase):
    def runtime_options(self):
        return {
            "sandbox_policy": {
                "type": "workspace-write", "writable_roots": [], "network_access": True,
                "exclude_tmpdir_env_var": False, "exclude_slash_tmp": False,
            },
            "approval_policy": "never", "approvals_reviewer": "user",
            "permission_profile": {"type": "managed", "network": "enabled", "file_system": {"type": "restricted"}},
            "file_system_sandbox_policy": {"kind": "restricted", "entries": []},
            "collaboration_mode": "default", "realtime_active": False,
            "cyber_access_program": "standard", "disabled_plugin_ids": [],
        }

    def test_only_inactive_exact_terminal_is_promoted_with_native_reset(self):
        session = Session(
            "app", "codex", "project", "project", "/test/project", "fixture",
            provider_id="provider", model="model", effort="low", permission_mode="acceptEdits",
            running=False, archived=False, background_active=False,
        )
        scope = AccountScope("codex", "fixture", "chatgpt")
        turn = TurnEvidence("turn", 1001, "failed", "model", "low", 1002,
                            self.runtime_options(),
                            "usageLimitExceeded", 1500, ("codex",))
        current = None
        def terminal_for_run(_session, start, end):
            if start <= current.started_at <= current.finished_at <= end + 2:
                return current
            return None

        reader = SimpleNamespace(
            latest=lambda _: current, creator_matches=lambda *_, **_kw: True, terminal_for_run=terminal_for_run,
        )
        client = SimpleNamespace(session_state=lambda _: session)
        binding = SimpleNamespace(check=lambda *_args, **_kw: scope)
        recovery = CodexRecovery(client, Path("/test/.codex/auth.json"), binding, clock=lambda: 1003)
        recovery.rollout = reader
        event = RunEvent(session, "failed", 1002, "cloudcli:1000000")
        raw = ObservationBatch({}, [event], {})

        current = replace(turn, started_at=900)
        self.assertEqual(recovery.enrich(raw).events, [event])
        current = replace(turn, status="cancelled")
        self.assertEqual(recovery.enrich(raw).events, [event])
        current = turn
        enriched = recovery.enrich(raw).events[-1]
        self.assertTrue(enriched.confirmed)
        self.assertEqual((enriched.turn_id, enriched.session.scope, enriched.retry_at), ("turn", scope, 1500))
        self.assertTrue(enriched.session.settings_verified)
        adapter = CodexAdapter()
        interruption = adapter.classify_terminal(enriched)
        self.assertEqual(interruption.kind, "rolling_usage")
        self.assertEqual(interruption.retry_at, 1500)
        self.assertTrue(recovery.verify_turn(enriched.session))
        self.assertEqual(recovery.enrich(replace(raw, cursors={"baseline_ms": 1002500})).events, [event])
        session = replace(session, effort="high")
        changed = recovery.enrich(raw).events[-1].session
        self.assertEqual(changed.effort, "low")
        self.assertFalse(changed.settings_verified)
        self.assertEqual(changed.settings_reason, "resume_effort_selection_changed")
        current = replace(turn, turn_id="manually-continued")
        self.assertFalse(recovery.verify_turn(enriched.session))

    def test_confirmation_requires_actual_original_model_effort_permissions_and_account(self):
        scope = AccountScope("codex", "fixture", "chatgpt")
        for effort, model in (("low", "model-a"), ("medium", "model-b"), ("high", "model-a")):
            with self.subTest(effort=effort, model=model):
                original = Session(
                    "app", "codex", "project", "project", "/test/project", "fixture", provider_id="provider",
                    model=model, effort=effort, permission_mode="acceptEdits", scope=scope,
                    latest_turn_id="original", effective_options=self.runtime_options(), archived=False,
                )
                native = original
                actual = TurnEvidence(
                    "next", 1100, "completed", model, effort, 1101, self.runtime_options(),
                    work_started=True, meter_bucket="codex", meter_plan="pro",
                )
                evidence = actual
                client = SimpleNamespace(session_state=lambda _: native)
                binding = SimpleNamespace(check=lambda *_args, **kw: scope if kw["reported_plan"] else None)
                recovery = CodexRecovery(client, Path("/test/.codex/auth.json"), binding)
                recovery.rollout = SimpleNamespace(match_resume=lambda *_: evidence)
                self.assertEqual(recovery.confirm(original, 1099, "exact"), 1100)
                for changes, reason in (
                    ({"model": "other-model"}, "resume_model_mismatch"),
                    ({"effort": "other-effort"}, "resume_effort_mismatch"),
                    ({"effort": None}, "resume_effort_unverified"),
                    ({"effective_options": {}}, "resume_permissions_unverified"),
                    ({"meter_plan": None}, "resume_account_scope_unverified"),
                ):
                    evidence = replace(actual, **changes)
                    self.assertEqual(recovery.confirm(original, 1099, "exact"), reason)
                changed_options = {**actual.effective_options, "sandbox_policy": {
                    **actual.sandbox_policy, "network_access": False,
                }}
                evidence = replace(actual, effective_options=changed_options)
                self.assertEqual(recovery.confirm(original, 1099, "exact"), "resume_effective_options_mismatch")
                evidence = replace(actual, work_started=False)
                self.assertIsNone(recovery.confirm(original, 1099, "exact"))
                native = replace(original, provider="gemini")
                self.assertEqual(recovery.confirm(original, 1099, "exact"), "resume_session_identity_mismatch")

    def test_bypass_permissions_recovery_preserves_danger_full_access_and_blocks_escalation(self):
        bypass_options = {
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
        scope = AccountScope("codex", "fixture", "chatgpt")
        session = Session(
            "app-bypass", "codex", "project", "project", "/test/project", "fixture",
            provider_id="provider-bypass", model="gpt-6.2-sol", effort="xhigh",
            permission_mode="bypassPermissions", running=False, archived=False, background_active=False,
        )
        turn = TurnEvidence(
            "turn-bypass", 1001, "failed", "gpt-6.2-sol", "xhigh", 1002,
            bypass_options, "usageLimitExceeded", 1600, ("codex",),
            meter_bucket="codex", meter_plan="plus",
        )
        reader = SimpleNamespace(
            latest=lambda _: turn,
            creator_matches=lambda *_, **_kw: True,
            terminal_for_run=lambda _s, start, end: turn if start <= turn.started_at <= turn.finished_at <= end + 2 else None,
            match_resume=lambda *_: TurnEvidence(
                "turn-bypass-next", 1700, "running", "gpt-6.2-sol", "xhigh", None,
                bypass_options, work_started=True, meter_bucket="codex", meter_plan="plus",
            ),
        )
        current_session = session
        client = SimpleNamespace(session_state=lambda _: current_session)
        binding = SimpleNamespace(check=lambda *_a, **_k: scope)
        recovery = CodexRecovery(client, Path("/test/.codex/auth.json"), binding, clock=lambda: 1003)
        recovery.rollout = reader
        enriched = recovery.enrich(ObservationBatch({}, [RunEvent(session, "failed", 1002, "cloudcli:1000000")], {})).events[-1]
        self.assertTrue(enriched.confirmed)
        self.assertTrue(enriched.session.settings_verified)
        self.assertEqual(enriched.session.permission_mode, "bypassPermissions")
        self.assertEqual(CodexAdapter().validate_resume(enriched.session).status, "ready")
        self.assertEqual(recovery.confirm(enriched.session, 1699, "resume"), 1700)

        # Switching UI permission away from bypassPermissions during wait invalidates resume.
        current_session = replace(session, permission_mode="acceptEdits")
        rechecked = recovery.session("app-bypass")
        self.assertFalse(rechecked.settings_verified)
        self.assertEqual(rechecked.settings_reason, "resume_permission_selection_unverified")

        # Fake UI escalation on a workspace-write turn must fail closed.
        turn = TurnEvidence(
            "turn-normal", 1001, "failed", "gpt-6.2-sol", "xhigh", 1002,
            self.runtime_options(), "usageLimitExceeded", 1600, ("codex",),
            meter_bucket="codex", meter_plan="plus",
        )
        current_session = replace(session, permission_mode="bypassPermissions")
        escalated = recovery.session("app-bypass")
        self.assertFalse(escalated.settings_verified)
        self.assertEqual(escalated.settings_reason, "resume_permission_selection_unverified")

    def test_real_rollout_over_8mib_enriches_and_confirms_and_reports_ceiling_overflow(self):
        import json
        from tempfile import TemporaryDirectory
        from unittest.mock import patch
        from cloudcli_autoresume.config import Config
        from cloudcli_autoresume.providers.rollout import CodexRollout
        from cloudcli_autoresume.scheduler import Scheduler
        from cloudcli_autoresume.state import StateStore

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            rollout = CodexRollout(root)
            provider_id = "018cc251-f400-7000-a000-000000000099"
            project_path = "/test/long-project"
            t0 = 1704067200
            rpath = rollout.sessions / "2024/01/01" / f"rollout-2024-01-01T00-00-00-{provider_id}.jsonl"
            rpath.parent.mkdir(parents=True)
            bypass_ctx = {
                "timestamp": "2024-01-01T00:00:01.000Z",
                "type": "turn_context",
                "payload": {
                    "turn_id": "turn-long-bypass",
                    "cwd": project_path,
                    "model": "gpt-6.2-sol",
                    "effort": "xhigh",
                    "approval_policy": "never",
                    "approvals_reviewer": "user",
                    "sandbox_policy": {"type": "danger-full-access"},
                    "permission_profile": {"type": "disabled"},
                    "collaboration_mode": {
                        "mode": "default",
                        "settings": {"model": "gpt-6.2-sol", "reasoning_effort": "xhigh"},
                    },
                    "realtime_active": False,
                    "cyber_access_program": "standard",
                    "disabled_plugin_ids": [],
                },
            }
            filler = json.dumps({
                "timestamp": "2024-01-01T00:00:02.000Z",
                "type": "response_item",
                "payload": {"opaque": "y" * 65536},
            }) + "\n"
            with rpath.open("w", encoding="utf-8") as handle:
                handle.write(json.dumps({
                    "timestamp": "2024-01-01T00:00:00.000Z",
                    "type": "session_meta",
                    "payload": {
                        "id": provider_id,
                        "cwd": project_path,
                        "originator": "codex_sdk_ts",
                        "model_provider": "openai",
                        "source": "exec",
                        "creator_account_id": "acct-1",
                        "creator_user_id": "user-1",
                    },
                }) + "\n")
                handle.write(json.dumps({
                    "timestamp": "2024-01-01T00:00:01.000Z",
                    "type": "event_msg",
                    "payload": {"type": "task_started", "turn_id": "turn-long-bypass"},
                }) + "\n")
                handle.write(json.dumps(bypass_ctx) + "\n")
                for _ in range(148):  # > 9.5 MiB
                    handle.write(filler)
                handle.write(json.dumps({
                    "timestamp": "2024-01-01T00:00:03.000Z",
                    "type": "event_msg",
                    "payload": {
                        "type": "token_count",
                        "rate_limits": {
                            "limit_id": "codex",
                            "plan_type": "plus",
                            "rate_limit_reached_type": "rate_limit_reached",
                            "primary": {"used_percent": 100.0, "resets_at": t0 + 18000},
                            "secondary": {"used_percent": 25.0, "resets_at": t0 + 604800},
                        },
                    },
                }) + "\n")
                handle.write(json.dumps({
                    "timestamp": "2024-01-01T00:00:04.000Z",
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": "turn-long-bypass",
                        "error": {"codex_error_info": "usage_limit_exceeded"},
                    },
                }) + "\n")

            scope = AccountScope("codex", "acct-1:user-1", "chatgpt")
            session = Session(
                "app-long", "codex", "proj", "proj", project_path, "Long Task",
                provider_id=provider_id, model="gpt-6.2-sol", effort="xhigh",
                permission_mode="bypassPermissions", running=False, archived=False, background_active=False,
            )
            client = SimpleNamespace(session_state=lambda _: session)
            binding = SimpleNamespace(check=lambda *_a, **_k: scope)
            recovery = CodexRecovery(client, root / "auth.json", binding, clock=lambda: t0 + 5)
            recovery.rollout = rollout

            raw = ObservationBatch(
                {}, [RunEvent(session, "failed", t0 + 4, f"cloudcli:{t0 * 1000}")], {},
            )
            enriched = recovery.enrich(raw)
            promoted = enriched.events[-1]
            self.assertTrue(promoted.confirmed)
            self.assertEqual(promoted.turn_id, "turn-long-bypass")
            self.assertEqual(promoted.session.permission_mode, "bypassPermissions")

            store = StateStore(root / "state")
            sched = Scheduler(
                store, Config(notification_delay=0), {"codex": CodexAdapter()},
                recovery.session, clock=lambda: t0 + 5, manual_review=lambda _: True,
            )
            sched.record_observations(enriched)
            tasks = list(store.read()["tasks"].values())
            self.assertEqual(len(tasks), 1)
            self.assertEqual(tasks[0]["status"], "waiting_quota")
            self.assertTrue(recovery.verify_turn(promoted.session))

            # If scan ceiling is exceeded, recovery records sanitized reason without confirming a blind send,
            # and Scheduler persists `rollout_turn_exceeds_scan_limit` even when upgrading an existing `observed` task!
            raw_overflow = ObservationBatch(
                {"baseline_ms": (t0 - 10) * 1000},
                [RunEvent(session, "failed", t0 + 4, f"cloudcli:{(t0 + 1) * 1000}")],
                {},
            )
            sched.record_observations(ObservationBatch(
                {"baseline_ms": (t0 - 10) * 1000},
                [RunEvent(session, "observed", t0 + 3, f"cloudcli:{(t0 + 1) * 1000}")],
                {},
            ))
            with (
                patch("cloudcli_autoresume.providers.rollout._FAST_TAIL", 1024 * 1024),
                patch("cloudcli_autoresume.providers.rollout._MAX_TAIL", 2 * 1024 * 1024),
            ):
                overflow_session = recovery.session("app-long")
                self.assertFalse(overflow_session.settings_verified)
                self.assertEqual(overflow_session.settings_reason, "rollout_turn_exceeds_scan_limit")
                overflow_batch = recovery.enrich(raw_overflow)
                self.assertEqual(len(overflow_batch.events), 1)
                self.assertFalse(overflow_batch.events[0].confirmed)
                self.assertEqual(
                    overflow_batch.events[0].session.settings_reason,
                    "rollout_turn_exceeds_scan_limit",
                )
                sched.record_observations(overflow_batch)
                overflow_tasks = [
                    t for t in store.read()["tasks"].values()
                    if t["run_id"] == f"cloudcli:{(t0 + 1) * 1000}"
                ]
                self.assertEqual(len(overflow_tasks), 1)
                self.assertEqual(overflow_tasks[0]["status"], "observed")
                self.assertEqual(overflow_tasks[0]["reason"], "rollout_turn_exceeds_scan_limit")
                self.assertEqual(
                    overflow_tasks[0]["session"]["settings_reason"],
                    "rollout_turn_exceeds_scan_limit",
                )
