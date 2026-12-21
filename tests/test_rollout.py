import json
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from cloudcli_autoresume.providers.base import Session
from cloudcli_autoresume.providers.rollout import (
    CodexRollout,
    FORK_CODEX_ORIGIN,
    OFFICIAL_CODEX_ORIGIN,
)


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
            approval_policy="never", approvals_reviewer="user", sandbox_policy={
                "type": "workspace-write", "writable_roots": [], "network_access": True,
                "exclude_tmpdir_env_var": False, "exclude_slash_tmp": False,
            },
            permission_profile={"type": "managed", "network": "enabled", "file_system": {"type": "restricted"}},
            file_system_sandbox_policy={"kind": "restricted", "entries": []},
            collaboration_mode={"mode": "default", "settings": {"model": "gpt-test", "reasoning_effort": "low"}},
            realtime_active=False, cyber_access_program="standard", disabled_plugin_ids=[],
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
            "limit_id": "codex", "plan_type": "pro", "rate_limit_reached_type": "rate_limit_reached",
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
        self.assertEqual(turn.sandbox_policy["type"], "workspace-write")
        self.assertEqual(turn.permission_profile["type"], "managed")
        self.assertEqual(turn.file_system_sandbox_policy["kind"], "restricted")
        self.assertEqual(turn.error_code, "usageLimitExceeded")
        self.assertEqual((turn.bucket_ids, turn.window_ids, turn.retry_at), (("codex",), ("primary",), T0 + 300))
        self.assertEqual((turn.meter_bucket, turn.meter_plan), ("codex", "pro"))
        self.assertIsNone(turn.runtime_issue())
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
        self.assertFalse(self.reader.creator_matches(SESSION, "account", "user", cloudcli=True))
        self.header["payload"].update(model_provider="openai", source="exec", originator="codex_sdk_ts")
        self.write(*start("verified"))
        self.assertTrue(self.reader.creator_matches(SESSION, "account", "user", cloudcli=True))
        self.assertFalse(
            self.reader.creator_matches(SESSION, "account", "user", allowed_origins=(FORK_CODEX_ORIGIN,))
        )
        self.header["payload"].update(model_provider="openai", source="vscode", originator="cloudcli")
        self.write(*start("verified-fork"))
        self.assertFalse(self.reader.creator_matches(SESSION, "account", "user", cloudcli=True))
        self.assertFalse(
            self.reader.creator_matches(SESSION, "account", "user", allowed_origins=(OFFICIAL_CODEX_ORIGIN,))
        )
        self.assertTrue(
            self.reader.creator_matches(SESSION, "account", "user", allowed_origins=(FORK_CODEX_ORIGIN,))
        )
        # Bare source=vscode with another originator (e.g. VS Code extension) must never match fork origin.
        for bad_originator, bad_source in (
            ("codex_vscode", "vscode"),
            ("vscode", "vscode"),
            ("codex_cli_rs", "cli"),
            ("cloudcli", "cli"),
        ):
            self.header["payload"].update(originator=bad_originator, source=bad_source)
            self.write(*start("untrusted-origin"))
            self.assertFalse(
                self.reader.creator_matches(
                    SESSION, "account", "user", allowed_origins=(OFFICIAL_CODEX_ORIGIN, FORK_CODEX_ORIGIN),
                )
            )
        # Subagent or auxiliary title-worker headers fail closed.
        self.header["payload"].update(
            originator="cloudcli", source="vscode", thread_source="cloudcli_title_worker",
        )
        self.write(*start("title-worker"))
        self.assertIsNone(self.reader.latest(SESSION))
        self.header["payload"].pop("thread_source", None)
        self.header["payload"]["source"] = {"subagent": "review"}
        self.write(*start("subagent-dict"))
        self.assertIsNone(self.reader.latest(SESSION))
        self.header["payload"].update(originator="codex_sdk_ts", source="exec")
        self.write(*start("verified"))
        self.assertNotIn("account", repr(self.reader.latest(SESSION)))

    def test_conflicting_settings_snapshot_invalidates_effective_options(self):
        self.write(*start("changed"), event("thread_settings_applied", 1, thread_id=PROVIDER_ID,
                   thread_settings={"approval_policy": "on-request"}),
                   event("task_complete", 2, turn_id="changed"))
        turn = self.reader.latest(SESSION)
        self.assertEqual(turn.status, "completed")
        self.assertEqual(turn.approval_policy, "never")
        self.assertEqual(turn.runtime_issue(), "resume_permissions_mismatch")

    def test_failed_turn_and_model_provenance_are_bounded_to_the_observed_run(self):
        self.write(*start("older"), event("task_complete", 1, turn_id="older"),
                   *start("failed", 2), event("token_count", 3, turn_id="older",
                                              rate_limits={"limit_id": "codex", "plan_type": "pro"}),
                   event("task_complete", 4, turn_id="failed", error={"codex_error_info": "usage_limit_exceeded"}))
        self.assertIsNone(self.reader.terminal_for_run(SESSION, T0, T0 + 4))
        self.assertIsNone(self.reader.terminal_for_run(SESSION, T0 + 2, T0 + 2))
        turn = self.reader.terminal_for_run(SESSION, T0 + 2, T0 + 4)
        self.assertEqual(turn.turn_id, "failed")
        self.assertIsNone(turn.meter_bucket)
        self.write(*start("rerouted"), event("model_reroute", 1, turn_id="rerouted"),
                   event("task_complete", 2, turn_id="rerouted"))
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_model_rerouted")

    def test_confirmation_requires_exact_immediate_user_item_then_work(self):
        prior = [*start("prior"), event("task_complete", 1, turn_id="prior")]
        user = item("next", 3, "UserMessage", content=[{"type": "text", "text": "resume intent", "text_elements": []}])
        output = item("next", 4, "AgentMessage", content=[{"type": "Text", "text": "work started"}])
        send_after = T0 + 1.5
        self.write(*prior, *start("next", 2), user,
                   row("response_item", 4, type="function_call", call_id="attempt"))
        self.assertFalse(self.reader.match_resume(SESSION, "prior", send_after, "resume intent").work_started)
        self.write(*prior, *start("next", 2), user, output)
        resumed = self.reader.match_resume(SESSION, "prior", send_after, "resume intent")
        self.assertEqual(resumed.turn_id, "next")
        self.assertTrue(resumed.work_started)
        self.assertNotIn("resume intent", repr(resumed))
        self.assertIsNone(self.reader.match_resume(SESSION, "prior", send_after, "resume"))
        self.assertIsNone(self.reader.match_resume(SESSION, "prior", T0 + 2.5, "resume intent"))
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", thread_id=OTHER_ID, status="completed", source="agent", exit_code=0))
        self.assertFalse(self.reader.match_resume(SESSION, "prior", send_after, "resume intent").work_started)
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", status="completed", source="user_shell", exit_code=0))
        self.assertFalse(self.reader.match_resume(SESSION, "prior", send_after, "resume intent").work_started)
        self.write(*prior, *start("next", 2), user,
                   item("next", 4, "CommandExecution", status="completed", source="agent", exit_code=0))
        self.assertTrue(self.reader.match_resume(SESSION, "prior", send_after, "resume intent").work_started)
        self.write(*prior, *start("next", 2), user, output, *start("manual", 5))
        self.assertIsNone(self.reader.match_resume(SESSION, "prior", send_after, "resume intent"))
        self.write(*prior, *start("next", 2), user, output, event("thread_rolled_back", 5, num_turns=1))
        self.assertIsNone(self.reader.match_resume(SESSION, "prior", send_after, "resume intent"))

    def test_tail_boundary_cannot_supply_an_unseen_predecessor(self):
        self.write(*start("prior"), row("response_item", 1, opaque="x" * 3000),
                   event("task_complete", 2, turn_id="prior"), *start("next", 3),
                   item("next", 4, "UserMessage", content=[{"type": "text", "text": "resume"}]),
                   item("next", 5, "AgentMessage", content=[{"type": "Text", "text": "work"}]))
        with patch("cloudcli_autoresume.providers.rollout._MAX_TAIL", 1600):
            self.assertEqual(self.reader.latest(SESSION).turn_id, "next")
            self.assertIsNone(self.reader.match_resume(SESSION, "prior", T0 + 2.5, "resume"))

    def test_same_turn_collaboration_kind_and_empty_auxiliary_meter_preserve_quota_evidence(self):
        context = dict(start("dec7-shape")[1])
        context["payload"] = dict(context["payload"], model="gpt-6.2-sol", effort="xhigh")
        del context["payload"]["collaboration_mode"]
        self.write(
            event("task_started", 0, turn_id="dec7-shape", collaboration_mode_kind="default"),
            context,
            event("token_count", 1, rate_limits={
                "limit_id": "codex",
                "plan_type": "plus",
                "rate_limit_reached_type": None,
                "primary": {"used_percent": 100.0, "resets_at": T0 + 18000},
                "secondary": {"used_percent": 40.0, "resets_at": T0 + 604800},
            }),
            event("token_count", 2, rate_limits={
                "limit_id": "premium",
                "plan_type": "plus",
                "rate_limit_reached_type": None,
                "primary": None,
                "secondary": None,
            }),
            event("task_complete", 3, turn_id="dec7-shape", error={"codex_error_info": "usage_limit_exceeded"}),
        )
        turn = self.reader.latest(SESSION)
        self.assertIsNone(turn.runtime_issue())
        self.assertEqual(turn.effective_options["collaboration_mode"], "default")
        self.assertEqual((turn.meter_bucket, turn.meter_plan), ("codex", "plus"))
        self.assertEqual((turn.error_code, turn.bucket_ids, turn.window_ids, turn.retry_at),
                         ("usageLimitExceeded", ("codex",), ("primary",), T0 + 18000))

    def test_missing_unproven_or_plan_collaboration_and_conflicting_meters_fail_closed(self):
        context = dict(start("unproven")[1])
        context["payload"] = dict(context["payload"])
        del context["payload"]["collaboration_mode"]
        self.write(event("task_started", 0, turn_id="unproven"), context,
                   event("task_complete", 1, turn_id="unproven"))
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_collaboration_mode_unverified")

        self.write(event("task_started", 0, turn_id="plan-turn", collaboration_mode_kind="plan"),
                   dict(context, payload=dict(context["payload"], turn_id="plan-turn")),
                   event("task_complete", 1, turn_id="plan-turn"))
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_collaboration_mode_unverified")

        custom_collab = dict(start("custom-inst")[1])
        custom_collab["payload"] = dict(custom_collab["payload"], collaboration_mode={
            "mode": "default",
            "settings": {"model": "gpt-test", "reasoning_effort": "low", "developer_instructions": "custom override"},
        })
        self.write(event("task_started", 0, turn_id="custom-inst"), custom_collab,
                   event("task_complete", 1, turn_id="custom-inst"))
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_collaboration_mode_unverified")

        # Two independent effective buckets must not guess a single bucket.
        self.write(
            *start("two-buckets"),
            event("token_count", 1, rate_limits={
                "limit_id": "codex", "plan_type": "plus",
                "primary": {"used_percent": 100.0, "resets_at": T0 + 600},
                "secondary": {"used_percent": 20.0, "resets_at": T0 + 3600},
            }),
            event("token_count", 2, rate_limits={
                "limit_id": "codex_spark", "plan_type": "plus",
                "primary": {"used_percent": 100.0, "resets_at": T0 + 900},
                "secondary": None,
            }),
            event("task_complete", 3, turn_id="two-buckets", error={"codex_error_info": "usage_limit_exceeded"}),
        )
        multi = self.reader.latest(SESSION)
        self.assertIsNone(multi.meter_bucket)
        self.assertIsNone(multi.retry_at)
        self.assertEqual(multi.bucket_ids, ("codex", "codex_spark"))

        # Auxiliary record carrying spend_control_reached maps to non-resumable billing limit.
        self.write(
            *start("spend-cap"),
            event("token_count", 1, rate_limits={
                "limit_id": "codex", "plan_type": "plus",
                "primary": {"used_percent": 80.0, "resets_at": T0 + 600},
            }),
            event("token_count", 2, rate_limits={
                "limit_id": "premium", "plan_type": "plus",
                "primary": None, "secondary": None, "spend_control_reached": True,
            }),
            event("task_complete", 3, turn_id="spend-cap", error={"codex_error_info": "usage_limit_exceeded"}),
        )
        self.assertEqual(self.reader.latest(SESSION).error_code, "billingLimitExceeded")

    def test_native_bypass_permissions_profile_verified_and_hybrid_mismatch_rejected(self):
        bypass_ctx = row(
            "turn_context", 0, turn_id="bypass-ok", cwd=PROJECT, model="gpt-test", effort="high",
            approval_policy="never", approvals_reviewer="user",
            sandbox_policy={"type": "danger-full-access"},
            permission_profile={"type": "disabled"},
            collaboration_mode={"mode": "default", "settings": {"model": "gpt-test", "reasoning_effort": "high"}},
            realtime_active=False, cyber_access_program="standard", disabled_plugin_ids=[],
        )
        self.write(event("task_started", 0, turn_id="bypass-ok"), bypass_ctx,
                   event("task_complete", 1, turn_id="bypass-ok"))
        bypass_turn = self.reader.latest(SESSION)
        self.assertIsNone(bypass_turn.runtime_issue())
        self.assertEqual(bypass_turn.sandbox_policy, {"type": "danger-full-access"})
        self.assertEqual(bypass_turn.permission_profile, {"type": "disabled"})
        self.assertIsNone(bypass_turn.file_system_sandbox_policy)

        # Sanitized Dec 19 Codex 0.179.0 real failure structure: cyber_access_program omitted -> verified;
        # non-standard Daybreak treatments (daybreak_blue / daybreak_red) -> fail closed.
        dec19_ctx = dict(bypass_ctx, payload=dict(
            bypass_ctx["payload"],
            turn_id="dec19-0179",
            model="gpt-6.3-astra",
            effort="high",
            collaboration_mode={
                "mode": "default",
                "settings": {"model": "gpt-6.3-astra", "reasoning_effort": "high"},
            },
        ))
        del dec19_ctx["payload"]["cyber_access_program"]
        self.header["payload"].update(model_provider="openai", originator="cloudcli", source="vscode")
        self.write(
            event("task_started", 0, turn_id="dec19-0179", collaboration_mode_kind="default"),
            dec19_ctx,
            event("token_count", 1, rate_limits={
                "limit_id": "codex",
                "plan_type": "pro",
                "primary": {"used_percent": 100.0, "window_minutes": 300, "resets_at": T0 + 17800},
                "secondary": {"used_percent": 51.0, "window_minutes": 10080, "resets_at": T0 + 360000},
            }),
            event("token_count", 2, rate_limits={
                "limit_id": "premium",
                "plan_type": None,
                "primary": None,
                "secondary": None,
            }),
            event("task_complete", 3, turn_id="dec19-0179", error={"codex_error_info": "usage_limit_exceeded"}),
        )
        dec19_turn = self.reader.latest(SESSION)
        self.assertIsNone(dec19_turn.runtime_issue())
        self.assertNotIn("cyber_access_program", dec19_turn.effective_options)
        self.assertEqual(dec19_turn.error_code, "usageLimitExceeded")
        self.assertEqual(dec19_turn.bucket_ids, ("codex",))
        self.assertEqual(dec19_turn.window_ids, ("primary",))
        self.assertEqual(dec19_turn.retry_at, T0 + 17800)

        for daybreak_val in ("daybreak_blue", "daybreak_red", "daybreakBlue", "daybreakRed", ""):
            bad_cyber = dict(dec19_ctx, payload=dict(
                dec19_ctx["payload"], turn_id=f"cyber-{daybreak_val or 'empty'}", cyber_access_program=daybreak_val,
            ))
            self.write(
                event("task_started", 0, turn_id=bad_cyber["payload"]["turn_id"]),
                bad_cyber,
                event("task_complete", 1, turn_id=bad_cyber["payload"]["turn_id"]),
            )
            self.assertEqual(
                self.reader.latest(SESSION).runtime_issue(),
                "resume_extra_runtime_settings_unverified",
            )
        bad_hybrid = dict(bypass_ctx, payload=dict(bypass_ctx["payload"], turn_id="bad-hybrid", sandbox_policy={
            "type": "workspace-write", "writable_roots": [], "network_access": True,
            "exclude_tmpdir_env_var": False, "exclude_slash_tmp": False,
        }))
        self.write(event("task_started", 0, turn_id="bad-hybrid"), bad_hybrid,
                   event("task_complete", 1, turn_id="bad-hybrid"))
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_permissions_unverified")

    def test_post_complete_applied_does_not_backfill_and_null_plan_auxiliary_preserved(self):
        context = dict(start("ended-unproven")[1])
        context["payload"] = dict(context["payload"])
        del context["payload"]["collaboration_mode"]
        self.write(
            event("task_started", 0, turn_id="ended-unproven"),
            context,
            event("task_complete", 1, turn_id="ended-unproven"),
            event("thread_settings_applied", 2, thread_id=PROVIDER_ID, thread_settings={
                "collaboration_mode": {
                    "mode": "default",
                    "settings": {"model": "gpt-test", "reasoning_effort": "low"},
                },
            }),
        )
        self.assertEqual(self.reader.latest(SESSION).runtime_issue(), "resume_collaboration_mode_unverified")

        # Empty auxiliary meter omitting plan_type (`None`) must not clear codex meter_plan.
        self.write(
            *start("null-aux-plan"),
            event("token_count", 1, rate_limits={
                "limit_id": "codex", "plan_type": "plus",
                "primary": {"used_percent": 100.0, "resets_at": T0 + 600},
                "secondary": {"used_percent": 15.0, "resets_at": T0 + 3600},
            }),
            event("token_count", 2, rate_limits={
                "limit_id": "premium", "plan_type": None, "primary": None, "secondary": None,
            }),
            event("task_complete", 3, turn_id="null-aux-plan", error={"codex_error_info": "usage_limit_exceeded"}),
        )
        aux_null = self.reader.latest(SESSION)
        self.assertEqual((aux_null.meter_bucket, aux_null.meter_plan), ("codex", "plus"))
        self.assertEqual(aux_null.bucket_ids, ("codex",))

        # Codex 0.177.4 omits empty writable_roots on workspace-write sandbox_policy.
        omitted_roots = dict(start("omitted-roots")[1])
        omitted_roots["payload"] = dict(omitted_roots["payload"], sandbox_policy={
            "type": "workspace-write", "network_access": False,
            "exclude_tmpdir_env_var": False, "exclude_slash_tmp": False,
        })
        self.write(event("task_started", 0, turn_id="omitted-roots"), omitted_roots,
                   event("task_complete", 1, turn_id="omitted-roots"))
        self.assertIsNone(self.reader.latest(SESSION).runtime_issue())

    def test_long_turn_over_8mib_and_two_turn_resume_and_scan_ceiling_fail_closed(self):
        filler_line = json.dumps(row("response_item", 1, opaque="x" * 65536)) + "\n"
        quota_token = event("token_count", 2, rate_limits={
            "limit_id": "codex",
            "plan_type": "plus",
            "rate_limit_reached_type": "rate_limit_reached",
            "primary": {"used_percent": 100.0, "resets_at": T0 + 18000},
            "secondary": {"used_percent": 40.0, "resets_at": T0 + 604800},
        })
        terminal = event("task_complete", 3, turn_id="long-9m", error={
            "message": "quota hit", "codex_error_info": "usage_limit_exceeded",
        })
        with self.path.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(self.header) + "\n")
            for record in start("long-9m", 0):
                handle.write(json.dumps(record) + "\n")
            for _ in range(150):  # ~9.6 MiB > 8 MiB _FAST_TAIL
                handle.write(filler_line)
            handle.write(json.dumps(quota_token) + "\n")
            handle.write(json.dumps(terminal) + "\n")

        self.assertGreater(self.path.stat().st_size, 9 * 1024 * 1024)
        latest_turn, latest_issue = self.reader.latest_with_issue(SESSION)
        self.assertIsNone(latest_issue)
        self.assertEqual(latest_turn.turn_id, "long-9m")
        self.assertEqual(latest_turn.error_code, "usageLimitExceeded")
        self.assertEqual((latest_turn.bucket_ids, latest_turn.window_ids, latest_turn.retry_at),
                         (("codex",), ("primary",), T0 + 18000))
        self.assertIsNone(latest_turn.runtime_issue())

        run_turn, run_issue = self.reader.terminal_for_run_with_issue(SESSION, T0, T0 + 4)
        self.assertIsNone(run_issue)
        self.assertEqual(run_turn.turn_id, "long-9m")
        self.assertEqual(run_turn.error_code, "usageLimitExceeded")

        # Append a second >5 MiB resumed turn so both turns cross the 8 MiB fast-tail boundary (~15 MiB total).
        user = item("resumed-9m", 5, "UserMessage", content=[{"type": "text", "text": "resume-token"}])
        output = item("resumed-9m", 6, "AgentMessage", content=[{"type": "Text", "text": "continuing"}])
        with self.path.open("a", encoding="utf-8") as handle:
            for record in start("resumed-9m", 4):
                handle.write(json.dumps(record) + "\n")
            handle.write(json.dumps(user) + "\n")
            for _ in range(80):  # ~5.2 MiB inside successor turn
                handle.write(filler_line)
            handle.write(json.dumps(output) + "\n")
            handle.write(json.dumps(quota_token) + "\n")
            handle.write(json.dumps(event("task_complete", 7, turn_id="resumed-9m")) + "\n")

        matched, match_issue = self.reader.match_resume_with_issue(
            SESSION, "long-9m", T0 + 3.5, "resume-token",
        )
        self.assertIsNone(match_issue)
        self.assertIsNotNone(matched)
        self.assertEqual(matched.turn_id, "resumed-9m")
        self.assertTrue(matched.work_started)

        # When _MAX_TAIL is capped below the single turn's span, fail closed with sanitized scan-limit reason.
        with (
            patch("cloudcli_autoresume.providers.rollout._FAST_TAIL", 2 * 1024 * 1024),
            patch("cloudcli_autoresume.providers.rollout._MAX_TAIL", 4 * 1024 * 1024),
        ):
            capped_latest, capped_issue = self.reader.latest_with_issue(SESSION)
            self.assertIsNone(capped_latest)
            self.assertEqual(capped_issue, "rollout_turn_exceeds_scan_limit")
            capped_match, capped_match_issue = self.reader.match_resume_with_issue(
                SESSION, "long-9m", T0 + 3.5, "resume-token",
            )
            self.assertIsNone(capped_match)
            self.assertEqual(capped_match_issue, "resume_rollout_exceeds_scan_limit")
