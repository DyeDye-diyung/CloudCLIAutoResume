import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cloudcli_autoresume.providers.base import Session
from cloudcli_autoresume.providers.rollout import CodexRollout


PROVIDER_ID = "018cc251-f400-7000-a000-000000000001"
OTHER_ID = "018cc251-f400-7000-a000-000000000002"
PROJECT = "/work/test-project"
SESSION = Session("app", "codex", "project", "project", PROJECT, "fixture", PROVIDER_ID)
T0 = 1704067200


def row(entry, second=0, **payload):
    return {"timestamp": f"2024-01-01T00:00:{second:02}.100Z", "type": entry, "payload": payload}


def event(kind, second=0, **fields):
    return row("event_msg", second, type=kind, **fields)


def start(turn_id, second=0):
    return [
        event("task_started", second, turn_id=turn_id),
        row("turn_context", second, turn_id=turn_id, cwd=PROJECT, model="gpt-test", effort="low",
            approval_policy="never", approvals_reviewer="user", sandbox_policy={"type": "workspace-write"},
            permission_profile={"type": "managed"}, file_system_sandbox_policy={"access": "restricted"},
            developer_instructions="sensitive instructions omitted from evidence"),
    ]


def item(turn_id, second, kind, *, thread_id=PROVIDER_ID, **fields):
    return event("item_completed", second, thread_id=thread_id, turn_id=turn_id,
                 item={"type": kind, "id": "fixture-item", **fields})


class CodexRolloutTests(unittest.TestCase):
    def setUp(self):
        home = TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.reader = CodexRollout(Path(home.name))
        self.path = self.reader.sessions / "2024/01/01" / f"rollout-2024-01-01T00-00-00-{PROVIDER_ID}.jsonl"
        self.path.parent.mkdir(parents=True)
        self.header = row("session_meta", id=PROVIDER_ID, cwd=PROJECT, cli_version="0.166.0")

    def write(self, *rows):
        with self.path.open("w", encoding="utf-8") as handle:
            for record in (self.header, *rows):
                handle.write(json.dumps(record) + "\n")

    def test_latest_records_exact_context_and_structured_terminal_quota(self):
        self.write(*start("failed"), event("token_count", 2, rate_limits={
            "limit_id": "codex", "rate_limit_reached_type": "rate_limit_reached",
            "primary": {"used_percent": 100.0, "resets_at": T0 + 300},
            "secondary": {"used_percent": 51.0, "resets_at": T0 + 600},
        }), event("task_complete", 3, turn_id="failed", error={
            "message": "sensitive error message", "codex_error_info": "usage_limit_exceeded",
        }))
        turn = self.reader.latest(SESSION)
        self.assertEqual((turn.turn_id, turn.status, turn.model, turn.effort), ("failed", "failed", "gpt-test", "low"))
        self.assertEqual((turn.started_at, turn.finished_at), (T0 + 0.1, T0 + 3.1))
        self.assertEqual(turn.approval_policy, "never")
        self.assertEqual(turn.approvals_reviewer, "user")
        self.assertEqual(turn.sandbox_policy, {"type": "workspace-write"})
        self.assertEqual(turn.permission_profile, {"type": "managed"})
        self.assertEqual(turn.file_system_sandbox_policy, {"access": "restricted"})
        self.assertEqual(turn.error_code, "usageLimitExceeded")
        self.assertEqual((turn.bucket_ids, turn.window_ids, turn.retry_at), (("codex",), ("primary",), T0 + 300))
        self.assertNotIn("sensitive", repr(turn))

    def test_errors_require_typed_terminal_and_explicit_window_report(self):
        self.write(*start("complete"), event("error", 1, codex_error_info="usage_limit_exceeded"),
                   event("task_complete", 2, turn_id="complete", last_agent_message="usage_limit_exceeded"))
        self.assertEqual(self.reader.latest(SESSION).status, "completed")
        self.assertIsNone(self.reader.latest(SESSION).error_code)
        self.write(*start("failed"), event("token_count", 1, rate_limits={
            "limit_id": "codex", "primary": {"used_percent": 100, "resets_at": T0 + 60},
        }), event("task_complete", 2, turn_id="failed", error={"codex_error_info": "rate_limit_exceeded"}))
        turn = self.reader.latest(SESSION)
        self.assertEqual(turn.error_code, "rateLimitExceeded")
        self.assertIsNone(turn.retry_at)
        self.assertFalse(turn.bucket_ids)
        self.write(*start("cancelled"), event("turn_aborted", 1, turn_id="cancelled", reason="interrupted"))
        self.assertEqual(self.reader.latest(SESSION).status, "cancelled")

    def test_wrong_identity_stale_archive_duplicate_or_partial_is_ambiguous(self):
        self.header["payload"]["id"] = OTHER_ID
        self.write(*start("wrong"))
        self.assertIsNone(self.reader.latest(SESSION))
        self.header["payload"]["id"] = PROVIDER_ID
        self.write(*start("verified"))
        self.assertIsNone(self.reader.latest(replace(SESSION, project_path="/wrong")))
        self.assertIsNone(self.reader.latest(replace(SESSION, archived=True)))
        duplicate = self.path.with_name(f"rollout-2024-01-01T00-01-00-{PROVIDER_ID}.jsonl")
        duplicate.write_bytes(self.path.read_bytes())
        self.assertIsNone(self.reader.latest(SESSION))
        duplicate.unlink()
        with self.path.open("ab") as handle:
            handle.write(b'{"type":"event_msg"')
        self.assertIsNone(self.reader.latest(SESSION))

    def test_creator_matches_both_fields_on_exact_rollout_only(self):
        self.header["payload"].update(creator_account_id="account", creator_user_id="user")
        self.write(*start("verified"))
        self.assertTrue(self.reader.creator_matches(SESSION, "account", "user"))
        self.assertFalse(self.reader.creator_matches(SESSION, "wrong", "user"))
        self.assertFalse(self.reader.creator_matches(SESSION, "account", "wrong"))
        self.assertFalse(self.reader.creator_matches(replace(SESSION, project_path="/wrong"), "account", "user"))
        self.assertNotIn("account", repr(self.reader.latest(SESSION)))

    def test_conflicting_settings_snapshot_invalidates_effective_options(self):
        self.write(*start("changed"), event("thread_settings_applied", 1, thread_id=PROVIDER_ID,
                   thread_settings={"approval_policy": "on-request"}),
                   event("task_complete", 2, turn_id="changed"))
        self.assertEqual(self.reader.latest(SESSION).status, "completed")
        self.assertFalse(self.reader.latest(SESSION).effective_options)

    def test_confirmation_requires_exact_immediate_user_item_then_work(self):
        prior = [*start("prior"), event("task_complete", 1, turn_id="prior")]
        user = item("next", 3, "UserMessage", content=[{"type": "text", "text": "resume intent", "text_elements": []}])
        output = item("next", 4, "AgentMessage", content=[{"type": "Text", "text": "work started"}])
        send_after = T0 + 1.5
        self.write(*prior, *start("next", 2), user,
                   row("response_item", 4, type="function_call", call_id="attempt"))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume intent"))
        self.write(*prior, *start("next", 2), user, output)
        resumed = self.reader.confirm(SESSION, "prior", send_after, "resume intent")
        self.assertEqual(resumed.turn_id, "next")
        self.assertNotIn("resume intent", repr(resumed))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume"))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", T0 + 2.5, "resume intent"))
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", thread_id=OTHER_ID, status="completed", source="agent", exit_code=0))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume intent"))
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", status="completed", source="user_shell", exit_code=0))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume intent"))
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", status="completed", source="agent", exit_code=0))
        self.assertTrue(self.reader.confirm(SESSION, "prior", send_after, "resume intent").work_started)
        self.write(*prior, *start("next", 2), user, output, *start("manual", 5))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume intent"))
        self.write(*prior, *start("next", 2), user, output, event("thread_rolled_back", 5, num_turns=1))
        self.assertIsNone(self.reader.confirm(SESSION, "prior", send_after, "resume intent"))

    def test_tail_boundary_cannot_supply_an_unseen_predecessor(self):
        self.write(*start("prior"), row("response_item", 1, opaque="x" * 3000),
                   event("task_complete", 2, turn_id="prior"), *start("next", 3),
                   item("next", 4, "UserMessage", content=[{"type": "text", "text": "resume"}]),
                   item("next", 5, "AgentMessage", content=[{"type": "Text", "text": "work"}]))
        with patch("cloudcli_autoresume.providers.rollout._MAX_TAIL", 1600):
            self.assertEqual(self.reader.latest(SESSION).turn_id, "next")
            self.assertIsNone(self.reader.confirm(SESSION, "prior", T0 + 2.5, "resume"))
