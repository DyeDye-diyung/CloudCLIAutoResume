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
    def test_only_inactive_exact_terminal_is_promoted_with_native_reset(self):
        session = Session(
            "app", "codex", "project", "project", "/test/project", "fixture",
            provider_id="provider", model="model", effort="low", permission_mode="acceptEdits",
            running=False, archived=False, background_active=False,
        )
        scope = AccountScope("codex", "fixture", "chatgpt")
        turn = TurnEvidence("turn", 1001, "failed", "model", "low", 1002,
                            {"sandbox_mode": "workspace-write", "approval_policy": "never"},
                            "usageLimitExceeded", 1500, ("codex",))
        current = None
        reader = SimpleNamespace(latest=lambda session: current, creator_matches=lambda *_: True)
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
        current = replace(turn, turn_id="manually-continued")
        self.assertFalse(recovery.verify_turn(enriched.session))
