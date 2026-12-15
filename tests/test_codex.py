from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import stat
import tempfile
from threading import Event
import time
import unittest
from unittest.mock import patch

from cloudcli_autoresume.providers.base import (
    AccountScope,
    Interruption,
    QuotaSnapshot,
    QuotaWindow,
    RunEvent,
    Session,
)
from cloudcli_autoresume.providers.codex import CodexAdapter


_FAKE_SERVER = """#!/usr/bin/python3
import fcntl
import json
import os
from pathlib import Path
import sys
import time

record = Path(__file__).with_name("record.json")
scenario = Path(__file__).with_name("scenario").read_text()
record.write_text(json.dumps({"pid": os.getpid(), "home": os.environ["CODEX_HOME"]}))

assert sys.argv[1:] == ["-c", 'cli_auth_credentials_store="file"', "-c", "analytics.enabled=false", "app-server", "--listen", "stdio://"]
private = Path(os.environ["CODEX_HOME"])
assert private == Path.cwd()
assert private.stat().st_mode & 0o077 == 0
assert "OPENAI_API_KEY" not in os.environ
assert (private / "auth.json").is_symlink()
assert str((private / "auth.json").readlink()).startswith("/proc/self/fd/")
with (private / "auth.json").open() as source:
    seals = fcntl.fcntl(source.fileno(), fcntl.F_GET_SEALS)
    assert seals & fcntl.F_SEAL_WRITE
    auth = json.load(source)
assert auth == {
    "auth_mode": "chatgpt",
    "tokens": {
        "id_token": "fake-id-secret",
        "access_token": "fake-access-secret",
        "account_id": "fake-account-ref",
        "login_owner_id": "fake-login-ref",
        "oauth_provenance": {"issuer": "https://issuer.test", "client_id": "fake-client-id"},
        "refresh_token": "",
    },
}

messages = []

def receive(method, request_id):
    message = json.loads(sys.stdin.readline())
    assert message.get("method") == method
    assert message.get("id") == request_id
    messages.append(message)
    record.write_text(json.dumps({
        "pid": os.getpid(), "home": str(private), "messages": messages,
    }))
    return message

def reply(request_id, **payload):
    print(json.dumps({"id": request_id, **payload}), flush=True)

receive("initialize", 1)
if scenario == "timeout":
    time.sleep(30)
reply(1, result={"unexpected": "fake-init-secret"})
receive("initialized", None)
assert receive("account/read", 2)["params"] == {"refreshToken": False}
if scenario == "signed_out":
    reply(2, result={"account": None})
else:
    reply(2, result={"account": {"type": "chatgpt", "email": "fake-email-secret"}})
receive("account/rateLimits/read", 3)

if scenario == "unauthorized":
    reply(3, error={"code": -32603, "message": "HTTP status 401 fake-error-secret"})
elif scenario == "rate_limited":
    reply(3, error={"code": -32603, "data": {"httpStatusCode": 429}, "message": "fake-error-secret"})
elif scenario == "refresh_request":
    print(json.dumps({"id": 9, "method": "account/chatgptAuthTokens/refresh"}), flush=True)
elif scenario == "malformed":
    print("fake-raw-secret", flush=True)
else:
    main = {
        "limitId": "codex",
        "limitName": "fake-bucket-label",
        "primary": {"usedPercent": 40, "windowDurationMins": 300, "resetsAt": 6000},
        "secondary": {"usedPercent": 56, "windowDurationMins": 10080, "resetsAt": 9500},
        "rateLimitReachedType": None,
    }
    extra = {
        "limitId": "codex-other",
        "primary": {"usedPercent": 87, "windowDurationMins": 60, "resetsAt": 1300},
        "secondary": None,
        "rateLimitReachedType": "workspace_member_usage_limit_reached",
    }
    if scenario == "partial":
        del extra["primary"]["usedPercent"]
    quota = {
        "accountId": "fake-account-ref",
        "rateLimits": main,
        "rateLimitsByLimitId": {"codex": main, "codex-other": extra},
        "ordinaryUsageAllowed": scenario != "denied",
        "rateLimitResetCredits": {"opaque": "fake-reset-secret"},
    }
    if scenario == "permission_unknown":
        quota["ordinaryUsageAllowed"] = None
    if scenario in {"watch", "watch_drop"}:
        main["primary"]["usedPercent"] = 100
        quota["rateLimitsByLimitId"] = {"codex": main}
        reply(3, result=quota)
        if scenario == "watch_drop":
            sys.exit(0)
        main["primary"].update(usedPercent=0, resetsAt=7200)
        notice = {"method": "account/rateLimits/updated", "params": {"rateLimits": main}}
        print(json.dumps(notice), flush=True)
        print(json.dumps(notice), flush=True)
        receive("account/rateLimits/read", 4)
        reply(4, result=quota)
        print(json.dumps(notice), flush=True)
    else:
        print(json.dumps({"method":"account/rateLimits/updated", "params": {"raw": "fake-notification-secret"}}), flush=True)
        reply(3, result=quota)

# The client owns teardown for both successful replies and early exits.
time.sleep(30)
"""


class CodexProbeTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.fake = self.directory / "fake-codex"
        self.fake.write_text(_FAKE_SERVER)
        self.fake.chmod(stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
        self.auth_file = self.directory / "auth.json"
        self.auth = {
            "auth_mode": "chatgpt",
            "OPENAI_API_KEY": "fake-api-secret",
            "unrelated": "fake-other-secret",
            "tokens": {
                "id_token": "fake-id-secret",
                "access_token": "fake-access-secret",
                "account_id": "fake-account-ref",
                "login_owner_id": "fake-login-ref",
                "oauth_provenance": {"issuer": "https://issuer.test", "client_id": "fake-client-id"},
                "refresh_token": "fake-refresh-secret",
            },
        }
        self.auth_file.write_text(json.dumps(self.auth))

    def run_probe(self, scenario, *, timeout=2):
        (self.directory / "scenario").write_text(scenario)
        snapshot = CodexAdapter(
            str(self.fake), self.auth_file, timeout=timeout,
            clock=lambda: 1234,
        ).read_quota(AccountScope("codex", "local-label", "chatgpt"))
        self.assertNotIn("secret", json.dumps(asdict(snapshot)))
        self.assertNotIn("fake-account-ref", repr(snapshot))
        self.assertEqual(json.loads(self.auth_file.read_text()), self.auth)
        record = json.loads((self.directory / "record.json").read_text())
        self.assertFalse(Path(record["home"]).exists())
        with self.assertRaises(ProcessLookupError):
            os.kill(record["pid"], 0)
        return snapshot, record.get("messages", [])

    def test_protocol_isolated_auth_and_two_baseline_windows(self):
        with patch.dict(os.environ, {"OPENAI_API_KEY": "fake-environment-secret"}):
            snapshot, messages = self.run_probe("ok")
        self.assertEqual([m["method"] for m in messages], [
            "initialize", "initialized", "account/read", "account/rateLimits/read",
        ])
        self.assertEqual(snapshot.status, "available")
        self.assertIsNone(snapshot.scope)
        self.assertEqual(snapshot.observed_at, 1234)
        self.assertEqual(
            [(w.bucket_id, w.duration_minutes, w.used_percent, w.resets_at) for w in snapshot.windows],
            [("codex", 300, 40, 6000), ("codex", 10080, 56, 9500), ("codex-other", 60, 87, 1300)],
        )
        self.assertTrue(all(not window.applies_to for window in snapshot.windows))
        self.assertEqual(snapshot.windows[-1].reached_type, "workspace_member_usage_limit_reached")

    def test_auth_and_rate_limit_failures_are_redacted(self):
        for scenario, status, reason in (
            ("unauthorized", "auth_required", "account_access_denied"),
            ("rate_limited", "rate_limited", "quota_probe_rate_limited"),
            ("refresh_request", "auth_required", "account_refresh_required"),
            ("malformed", "unknown", "quota_probe_failed"),
            ("signed_out", "auth_required", "account_unavailable"),
        ):
            with self.subTest(scenario=scenario):
                snapshot, messages = self.run_probe(scenario)
                self.assertEqual((snapshot.status, snapshot.reason), (status, reason))
                self.assertEqual(snapshot.windows, ())
                if scenario == "signed_out":
                    self.assertEqual(messages[-1]["method"], "account/read")

    def test_one_deadline_kills_and_reaps_a_nonresponsive_child(self):
        started = time.monotonic()
        snapshot, messages = self.run_probe("timeout", timeout=.5)
        self.assertEqual(snapshot.status, "timeout")
        self.assertLess(time.monotonic() - started, 2)
        self.assertEqual([m["method"] for m in messages], ["initialize"])

    def test_watch_wakes_reuses_read_connection_and_coalesces_echoes(self):
        (self.directory / "scenario").write_text("watch")
        adapter = CodexAdapter(str(self.fake), self.auth_file, timeout=2)
        adapter.watch_quota(True)
        self.addCleanup(adapter.watch_quota, False)
        self.assertEqual(adapter.read_quota().windows[0].used_percent, 100)
        record_path = self.directory / "record.json"
        initial = json.loads(record_path.read_text())
        start = time.monotonic()
        self.assertTrue(adapter.wait_for_quota_change(2, Event()))
        self.assertLess(time.monotonic() - start, 1.5)
        reread = adapter.read_quota()
        self.assertEqual((reread.windows[0].used_percent, reread.windows[0].resets_at), (0, 7200))
        self.assertFalse(adapter.wait_for_quota_change(.03, Event()))
        record = json.loads(record_path.read_text())
        self.assertEqual(record["pid"], initial["pid"])
        self.assertEqual([m["method"] for m in record["messages"]], [
            "initialize", "initialized", "account/read", "account/rateLimits/read", "account/rateLimits/read",
        ])
        adapter.watch_quota(False)
        self.assertFalse(Path(record["home"]).exists())

    def test_disconnected_watch_still_allows_fallback_reads_and_reconnects(self):
        scenario = self.directory / "scenario"
        scenario.write_text("watch_drop")
        adapter = CodexAdapter(str(self.fake), self.auth_file, timeout=2)
        adapter.watch_quota(True)
        self.addCleanup(adapter.watch_quota, False)
        self.assertEqual(adapter.read_quota().status, "available")
        self.assertFalse(adapter.wait_for_quota_change(.05, Event()))
        scenario.write_text("ok")
        self.assertEqual(adapter.read_quota().status, "available")
        self.assertIsNone(adapter._watch_rpc)
        scenario.write_text("watch")
        with patch.object(adapter, "_watch_retry_at", 0):
            self.assertEqual(adapter.read_quota().status, "available")
            self.assertTrue(adapter.wait_for_quota_change(.5, Event()))

    def test_partial_data_and_explicit_ordinary_use_permission(self):
        partial, _ = self.run_probe("partial")
        self.assertEqual((partial.status, partial.reason), ("unknown", "quota_data_incomplete"))
        self.assertEqual(len(partial.windows), 3)
        self.assertIsNone(partial.windows[-1].used_percent)
        denied, _ = self.run_probe("denied")
        self.assertEqual((denied.status, denied.reason), ("available", "ordinary_usage_denied"))
        unknown, _ = self.run_probe("permission_unknown")
        self.assertEqual(unknown.reason, "ordinary_usage_unverified")

    def test_concurrent_probes_share_only_the_read_only_auth_source(self):
        executables = []
        for name in ("first", "second"):
            directory = self.directory / name
            directory.mkdir()
            executable = directory / "fake-codex"
            executable.write_text(_FAKE_SERVER)
            executable.chmod(0o700)
            (directory / "scenario").write_text("ok")
            executables.append(executable)
        with ThreadPoolExecutor(max_workers=2) as pool:
            snapshots = list(pool.map(
                lambda exe: CodexAdapter(str(exe), self.auth_file).read_quota(), executables,
            ))
        records = [json.loads(exe.with_name("record.json").read_text()) for exe in executables]
        self.assertEqual([snapshot.status for snapshot in snapshots], ["available", "available"])
        self.assertNotEqual(records[0]["home"], records[1]["home"])
        self.assertTrue(all(not Path(record["home"]).exists() for record in records))
        self.assertEqual(json.loads(self.auth_file.read_text()), self.auth)


class CodexDecisionTest(unittest.TestCase):
    def setUp(self):
        self.scope = AccountScope("codex", "fake-scope", "chatgpt")
        self.session = Session(
            "app", "codex", "project", "Project", "/example", "Session", "provider-id",
            "example-model", "high", "acceptEdits", self.scope,
            {"sandbox_mode": "workspace-write", "approval_policy": "never"},
            latest_turn_id="turn", settings_verified=True,
        )
        self.primary = QuotaWindow("codex", "primary", "five_hour", 300, 100, resets_at=1200)
        self.secondary = QuotaWindow("codex", "secondary", "weekly", 10080, 100, resets_at=5600)
        self.snapshot = QuotaSnapshot("codex", self.scope, 1000, "available", (self.primary, self.secondary))
        self.adapter = CodexAdapter(probe=lambda _: self.snapshot)
        self.event = RunEvent(
            self.session, "failed", 900, "run", "turn", True, "usageLimitExceeded",
            ("codex",), confirmed=True,
        )
        self.interruption = self.adapter.classify_terminal(self.event)

    def test_only_precise_confirmed_terminal_events_are_actionable(self):
        self.assertTrue(self.interruption.confirmed)
        self.assertEqual(self.interruption.kind, "rolling_usage")
        self.assertIsNone(self.adapter.classify_terminal(replace(self.event, kind="retrying")))
        for props in (
            {"turn_id": None}, {"coverage_complete": False}, {"error_code": "429"},
            {"turn_id": "different-turn"}, {"confirmed": False},
            {"error_code": "rateLimitExceeded"},
        ):
            with self.subTest(props=props):
                self.assertFalse(self.adapter.classify_terminal(replace(self.event, **props)).confirmed)
        auth = self.adapter.classify_terminal(replace(self.event, error_code="unauthorized"))
        self.assertEqual(self.adapter.decide_readiness(auth, self.snapshot, self.session, 1000).status, "attention")
        self.assertFalse(auth.resumable)
        billing = self.adapter.classify_terminal(replace(self.event, error_code="creditsExhausted"))
        self.assertFalse(billing.resumable)
        network = self.adapter.classify_terminal(replace(self.event, error_code="httpConnectionFailed"))
        self.assertEqual(network.kind, "network")
        self.assertFalse(network.resumable)

    def test_readiness_requires_all_windows_and_latest_reset(self):
        def decision(snapshot, now=1000, session=self.session):
            return self.adapter.decide_readiness(self.interruption, snapshot, session, now)

        self.assertEqual(decision(self.adapter.read_quota(self.scope)).next_check_at, 5600)
        weekly_blocked = replace(self.snapshot, windows=(replace(self.primary, used_percent=0), self.secondary))
        five_hour_blocked = replace(self.snapshot, windows=(self.primary, replace(self.secondary, used_percent=0)))
        self.assertEqual(decision(weekly_blocked).next_check_at, 5600)
        self.assertEqual(decision(five_hour_blocked).next_check_at, 1200)
        self.assertEqual(decision(weekly_blocked).blocking_windows[0].kind, "weekly")
        reported = replace(five_hour_blocked, windows=tuple(
            replace(window, reached_type="rate_limit_reached") for window in five_hour_blocked.windows
        ))
        self.assertEqual(decision(reported).next_check_at, 1200)
        self.assertEqual(tuple(w.kind for w in decision(reported).blocking_windows), ("five_hour",))
        recovered = replace(self.snapshot, windows=(
            replace(self.primary, used_percent=0), replace(self.secondary, used_percent=99),
        ))
        self.assertEqual(decision(recovered).status, "ready")
        unclear = replace(recovered, windows=tuple(
            replace(window, reached_type="rate_limit_reached") for window in recovered.windows
        ))
        self.assertEqual((decision(unclear).status, decision(unclear).next_check_at), ("wait", 1200))
        self.assertEqual(decision(replace(recovered, scope=None)).reason, "quota_scope_unverified")
        self.assertEqual(decision(recovered, now=1121).reason, "quota_snapshot_stale")
        self.assertEqual(decision(replace(recovered, windows=(self.primary,))).reason, "quota_windows_incomplete")
        self.assertEqual(decision(recovered, session=replace(self.session, model="other")).status, "ready")
        self.assertEqual(
            decision(replace(recovered, reason="ordinary_usage_unverified")).status,
            "unknown",
        )
        unknown_reset = replace(self.snapshot, windows=(replace(self.primary, resets_at=None), self.secondary))
        self.assertEqual(decision(unknown_reset).status, "wait")
        self.assertIsNone(decision(unknown_reset).next_check_at)

    def test_distinct_quota_scope_cannot_release_the_shared_account(self):
        general = replace(self.snapshot, windows=(
            replace(self.primary, used_percent=0), replace(self.secondary, used_percent=0),
        ))
        distinct = QuotaWindow("other-meter", "primary", "rolling", 60, 0, resets_at=4400)
        unknown = self.adapter.decide_readiness(
            self.interruption, replace(general, windows=(*general.windows, distinct)), self.session, 1000,
        )
        self.assertEqual((unknown.status, unknown.reason), ("unknown", "quota_meter_unverified"))
        decision = self.adapter.decide_readiness(
            replace(self.interruption, bucket_ids=("other-meter",)), general, self.session, 1000,
        )
        self.assertEqual((decision.status, decision.reason), ("attention", "quota_interruption_scope_unverified"))

    def test_another_provider_or_meter_cannot_share_codex_quota(self):
        for other in (AccountScope("gemini", self.scope.account_ref, "chatgpt"),
                      AccountScope("codex", self.scope.account_ref, "api")):
            with self.subTest(scope=other):
                self.assertEqual(self.adapter.read_quota(other).status, "unsupported")
                self.assertEqual(
                    self.adapter.decide_readiness(
                        self.interruption, replace(self.snapshot, scope=other),
                        replace(self.session, scope=other, provider=other.provider), 1000,
                    ).reason, "quota_scope_unverified",
                )

    def test_temporary_retry_requires_a_new_same_scope_read(self):
        interruption = self.adapter.classify_terminal(
            replace(self.event, error_code="rateLimitExceeded", retry_at=1100),
        )
        self.assertTrue(interruption.confirmed)
        self.assertEqual(
            self.adapter.decide_readiness(interruption, self.snapshot, self.session, 1000).next_check_at,
            1100,
        )
        self.assertEqual(
            self.adapter.decide_readiness(interruption, self.snapshot, self.session, 1100).reason,
            "quota_snapshot_precedes_retry",
        )
        unknown_bucket = replace(interruption, bucket_ids=())
        self.assertEqual(
            self.adapter.decide_readiness(unknown_bucket, replace(self.snapshot, observed_at=1100),
                                          self.session, 1100).status, "wait",
        )

    def test_resume_requires_a_supported_explicit_permission_mode_and_settings(self):
        for effort in ("high", "medium", "low"):
            with self.subTest(effort=effort):
                self.assertEqual(self.adapter.validate_resume(replace(self.session, effort=effort)).status, "ready")
        for changes in (
            {"provider_id": None}, {"settings_verified": False},
            {"permission_mode": "default"}, {"permission_mode": "unexpected"},
            {"effort": "unsupported"}, {"effective_options": {"approval_policy": "on-request"}},
        ):
            with self.subTest(changes=changes):
                self.assertEqual(
                    self.adapter.validate_resume(replace(self.session, **changes)).status, "attention",
                )
        missing_effort = replace(self.session, effort=None)
        self.assertEqual(self.adapter.validate_resume(missing_effort).reason, "original_effort_unverified")
        mismatched = replace(self.session, settings_verified=False, settings_reason="original_effort_mismatch")
        self.assertEqual(self.adapter.validate_resume(mismatched).reason, "original_effort_mismatch")

    def test_validate_resume_accepts_verified_bypass_and_rejects_mismatched_profiles(self):
        bypass = replace(
            self.session,
            effort="xhigh",
            permission_mode="bypassPermissions",
            effective_options={
                "sandbox_policy": {"type": "danger-full-access"},
                "approval_policy": "never",
                "approvals_reviewer": "user",
                "permission_profile": {"type": "disabled"},
                "file_system_sandbox_policy": None,
            },
        )
        self.assertEqual(self.adapter.validate_resume(bypass).status, "ready")
        for bad_options in (
            {**bypass.effective_options, "approval_policy": "on-request"},
            {**bypass.effective_options, "sandbox_policy": {"type": "workspace-write"}},
            {**bypass.effective_options, "file_system_sandbox_policy": {"kind": "restricted", "entries": []}},
        ):
            self.assertEqual(
                self.adapter.validate_resume(replace(bypass, effective_options=bad_options)).status,
                "attention",
            )


if __name__ == "__main__":
    unittest.main()
