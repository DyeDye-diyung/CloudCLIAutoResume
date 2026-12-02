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
        self.assertEqual(interruption.retry_at, 1500)
        self.assertEqual(adapter.decide_readiness(interruption, None, enriched.session, 1200).next_check_at, 1500)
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
