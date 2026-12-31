import base64
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import datetime
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import cloudcli_autoresume.__main__ as app
from cloudcli_autoresume.cloudcli import ObservationBatch
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.providers.base import Session
from cloudcli_autoresume.providers.binding import (
    CodexBinding,
    ForkCodexBinding,
    _capture,
    _argv_matches,
    _file_version,
    _identity_ref,
    _rollout_bucket,
    _Unverified,
    _WaitingForMeter,
    _WaitingForRun,
    main,
)
from cloudcli_autoresume.state import StateStore


class CodexBindingTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.home = self.directory / ".codex"
        self.home.mkdir()
        self.project = self.directory / "workspace"
        self.project.mkdir()
        self.auth = self.home / "auth.json"
        self.write_auth("workspace-a", "user-a")
        self.attestation = self.directory / "binding.json"
        self.binary = self.directory / "codex"
        self.binary.touch()
        self.generation = ["boot", 3, 1, [1, 2, 3, 4]]
        self.binding = CodexBinding(self.attestation, self.auth, str(self.binary))
        self.metadata = {
            "version": 1, "origin": self.binding.cloudcli_url,
            "project": str(self.project), "model": "gpt-model", "bucket": "codex",
            "codex_home": str(self.home), "service": self.generation, "binary": str(self.binary),
            "binary_version": _file_version(self.binary),
            "identity_ref": _identity_ref(("workspace-a", "user-a", "plus")),
            "account_ref": "local-" + "b" * 24,
            "captured_at": 1000,
            "config_version": None,
        }
        self.attestation.write_text(json.dumps(self.metadata))
        self.attestation.chmod(0o600)
        self.start_patch("binding._service", return_value=({"HOME": str(self.directory)}, self.generation))
        self.start_patch("codex._probe_binary", return_value=self.binary)
        self.response = {
            "accountId": "workspace-a", "rateLimits": {"limitId": "codex", "planType": "plus"},
            "rateLimitsByLimitId": {"codex": {}},
        }

    def start_patch(self, name, **kwargs):
        patcher = patch("cloudcli_autoresume.providers." + name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def write_auth(self, workspace, user):
        claims = {"iss": "https://auth.openai.com", "https://api.openai.com/auth": {
            "chatgpt_account_id": workspace, "chatgpt_user_id": user, "chatgpt_plan_type": "plus",
        }}
        payload = base64.urlsafe_b64encode(json.dumps(claims).encode()).decode().rstrip("=")
        token = f"synthetic.{payload}.signature"
        self.auth.write_text(json.dumps({
            "auth_mode": "chatgpt", "tokens": {
                "account_id": workspace, "id_token": token, "access_token": token,
            },
        }))
        self.auth.chmod(0o600)

    def check(self):
        return self.binding.check("gpt-model", project_path=str(self.project))

    def test_exact_project_model_and_server_meter(self):
        scope = self.check()
        self.assertIsNotNone(scope)
        self.assertEqual(scope, self.binding.check_quota(self.response))
        self.assertNotIn("workspace-a", repr(scope))
        self.assertIsNone(self.binding.check("different-model", project_path=str(self.project)))
        self.assertIsNone(self.binding.check("gpt-model", project_path=str(self.directory)))
        self.assertIsNone(self.binding.check_quota({**self.response, "accountId": "different"}))
        self.assertIsNone(self.binding.check_quota({"rateLimits": self.response["rateLimits"]}))
        self.assertIsNone(self.binding.check_quota({**self.response, "rateLimitsByLimitId": {"other": {}}}))

    def instance_binding(self):
        files = [[name, [1, 2, 3, 4]] for name in ("resolver", "runtime", "sdk")]
        files.append([str(self.binary), _file_version(self.binary)])
        instance_facts = self.start_patch("binding._instance_facts", return_value=files)
        self.metadata.update(version=2, instance_files=files)
        self.metadata.pop("project")
        self.metadata.pop("model")
        self.attestation.write_text(json.dumps(self.metadata))
        return instance_facts

    def updated_runtime(self):
        instance_facts = self.instance_binding()
        self.binary.write_bytes(b"updated codex")
        instance_facts.return_value = [*self.metadata["instance_files"][:3],
                                       [str(self.binary), _file_version(self.binary)]]
        resolver = self.start_patch("binding._verify_resolver", return_value=instance_facts.return_value)
        probe = self.start_patch("codex._run_probe", return_value=self.response)
        return instance_facts, resolver, probe

    def test_runtime_update_renews_the_same_instance_scope(self):
        facts, resolver, probe = self.updated_runtime()
        self.assertEqual(self.binding.instance_status(), "cloudcli_runtime_files_changed")
        probe.assert_not_called()
        status, refreshed_at = self.binding.check_instance(refresh_timeout=8)
        self.assertEqual(status, "verified")
        self.assertGreater(refreshed_at, self.metadata["captured_at"])
        resolver.assert_called_once_with({"HOME": str(self.directory)}, self.generation[1], self.binary)
        probe.assert_called_once_with(str(self.binary), self.auth, 8)
        self.assertEqual(json.loads(self.attestation.read_text()), dict(
            self.metadata, instance_files=facts.return_value, binary_version=_file_version(self.binary),
            refreshed_at=refreshed_at,
        ))
        self.assertEqual(self.binding.instance_status(), "verified")
        self.assertEqual(self.binding.check_quota(self.response), self.binding.instance_scope())

    def test_runtime_update_requires_original_cloudcli_files_and_account(self):
        facts, resolver, probe = self.updated_runtime()
        updated = facts.return_value
        facts.return_value = [["resolver", [1, 2, 3, 5]], *updated[1:]]
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("cloudcli_runtime_files_changed", None))
        facts.return_value = updated
        self.write_auth("workspace-a", "user-b")
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("binding_identity_changed", None))
        resolver.assert_not_called()
        probe.assert_not_called()
        self.assertEqual(json.loads(self.attestation.read_text()), self.metadata)

    def test_runtime_update_requires_matching_resolver_and_server_meter(self):
        _, resolver, probe = self.updated_runtime()
        resolver.side_effect = _Unverified("cloudcli_codex_selection_unverified")
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("cloudcli_codex_selection_unverified", None))
        probe.assert_not_called()
        resolver.side_effect = None
        probe.return_value = dict(self.response, rateLimitsByLimitId={"other": {}})
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("probe_workspace_plan_or_bucket_differs", None))
        self.assertEqual(json.loads(self.attestation.read_text()), self.metadata)

    def test_runtime_update_does_not_replace_a_concurrent_binding(self):
        _, _, probe = self.updated_runtime()
        manual = dict(self.metadata, account_ref="local-" + "c" * 24)

        def probe_during_rebind(*_):
            self.attestation.write_text(json.dumps(manual))
            return self.response

        probe.side_effect = probe_during_rebind
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("binding_changed_during_refresh", None))
        self.assertEqual(json.loads(self.attestation.read_text()), manual)

    def test_config_change_rejects_unrecognized_keys_and_auth_overrides(self):
        self.instance_binding()
        probe = self.start_patch("codex._run_probe", return_value=self.response)
        config = self.home / "config.toml"
        config.write_text('unrecognized_setting = true\n')
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("binding_config_changed", None))
        config.write_text('model_provider = "other"\n')
        self.assertEqual(self.binding.check_instance(refresh_timeout=8), ("runtime_config_override", None))
        probe.assert_not_called()
        self.assertEqual(json.loads(self.attestation.read_text()), self.metadata)

    def test_auto_refreshes_config_and_reports_one_durable_success(self):
        facts = self.instance_binding()
        config_file = self.home / "config.toml"
        config_file.write_text(f'[projects."{self.project}"]\ntrust_level = "trusted"\n')
        resolver = self.start_patch("binding._verify_resolver", return_value=facts.return_value)
        probe = self.start_patch("codex._run_probe", return_value=self.response)
        config = Config(codex_auth_file=str(self.auth), codex_binding_file=str(self.attestation),
                        codex_executable=str(self.binary))
        store = StateStore(self.directory / "state")
        client = Mock()
        client.poll.side_effect = lambda _: ObservationBatch(discovery={}, events=[], cursors={})
        with (patch.object(app, "_client", return_value=client),
              patch.object(app, "Scheduler", autospec=True) as scheduler,
              patch.object(app, "send_wechat", return_value=True) as webhook):
            scheduler.return_value.refresh_unbound.return_value = None
            app._observe(config, store, True, "observe")
            self.assertEqual(store.read()["discovery"]["codex_instance_binding"], "binding_config_changed")
            webhook.assert_not_called()
            probe.assert_not_called()
            config_file.write_text('unrecognized_setting = true\n')
            app._observe(config, store, True, "auto")
            self.assertEqual(store.read()["discovery"]["codex_instance_binding"], "binding_config_changed")
            webhook.assert_not_called()
            probe.assert_not_called()
            config_file.write_text(f'[projects."{self.project}"]\ntrust_level = "trusted"\n')
            app._observe(config, store, True, "auto")
            app._observe(config, StateStore(store.directory), True, "auto")
            self.assertEqual(store.read()["discovery"]["codex_instance_binding"], "verified")
            webhook.assert_called_once()
            self.assertIn("Codex 实例绑定已自动恢复", webhook.call_args.args[1])
            self.assertIn("完成时间", webhook.call_args.args[1])
            client.send_resume.assert_not_called()

        resolver.assert_called_once()
        probe.assert_called_once()
        saved = json.loads(self.attestation.read_text())
        self.assertEqual(saved["account_ref"], self.metadata["account_ref"])
        self.assertEqual(saved["config_version"], _file_version(config_file))
        self.assertEqual(saved["captured_at"], saved["refreshed_at"])
        self.assertEqual(store.read()["notification_outbox"]["codex_binding_refreshed"]["last"]["status"], "sent")
        turn = {"creator_matches": lambda *_: True, "reported_bucket": "codex", "reported_plan": "plus"}
        self.assertIsNone(self.binding.check("gpt-model", project_path=str(self.project),
                                             turn_started_at=saved["captured_at"] - 1, **turn))
        self.assertEqual(self.binding.check("gpt-model", project_path=str(self.project),
                                            turn_started_at=saved["captured_at"] + 1, **turn), self.binding.instance_scope())

    def test_instance_binding_shares_projects_and_models_only_with_matching_meter_and_origin(self):
        self.instance_binding()
        second_project = self.directory / "second"
        second_project.mkdir()
        facts = {"creator_matches": lambda *identity: identity == ("workspace-a", "user-a"),
                 "turn_started_at": 1001, "reported_bucket": "codex", "reported_plan": "plus"}
        first = self.binding.check("model-a", project_path=str(self.project), **facts)
        self.assertIsNotNone(first)
        self.assertEqual(first, self.binding.check("model-b", project_path=str(second_project), **facts))
        for change in ({"reported_bucket": None}, {"reported_plan": "other"}, {"creator_matches": None}):
            self.assertIsNone(self.binding.check("model-b", project_path=str(second_project), **(facts | change)))
        (second_project / ".codex").mkdir()
        (second_project / ".codex/config.toml").write_text('model_provider = "other"\n')
        self.assertIsNone(self.binding.check("model-b", project_path=str(second_project), **facts))

    def test_instance_boot_reuse_requires_same_service_and_runtime(self):
        self.instance_binding()
        pids = self.directory / ".pm2/pids"
        pids.mkdir(parents=True)
        (pids / "cloudcli-ui-1.pid").write_text("4\n")
        self.start_patch("binding.Path.home", return_value=self.directory)
        env = {"HOME": str(self.directory)}
        launches = {4: ["new-boot", 4, 2, self.generation[3]]}

        def service(pid, _):
            if pid not in launches:
                raise FileNotFoundError
            return env, launches[pid]

        self.start_patch("binding._service", side_effect=service)
        self.assertEqual(self.binding.instance_status(), "verified")
        launches[4] = ["new-boot", 4, 2, [0]]
        self.assertEqual(self.binding.instance_status(), "binding_launcher_generation_changed")
        launches.clear()
        self.assertEqual(self.binding.instance_status(), "binding_service_changed")

    def test_auth_user_change_inside_same_workspace_invalidates(self):
        self.write_auth("workspace-a", "user-b")
        self.assertIsNone(self.check())
        self.assertIsNone(self.binding.check_quota(self.response))

    def test_historical_turn_and_different_creator_are_unbound(self):
        self.assertIsNone(self.binding.check("gpt-model", project_path=str(self.project), turn_started_at=999))
        self.assertIsNone(self.binding.check(
            "gpt-model", project_path=str(self.project), creator_matches=lambda *_: False,
        ))
        self.assertEqual(self.check(), self.binding.check(
            "gpt-model", project_path=str(self.project), turn_started_at=1001,
            creator_matches=lambda account, user: (account, user) == ("workspace-a", "user-a"),
        ))

    def test_missing_host_evidence_and_project_override_leave_unbound(self):
        config = self.project / ".codex" / "config.toml"
        config.parent.mkdir()
        config.write_text('model_provider = "other"\n')
        self.assertIsNone(self.check())
        config.unlink()
        self.start_patch("binding._service", side_effect=PermissionError)
        self.assertIsNone(self.check())

    def test_changed_generation_and_public_attestation_leave_unbound(self):
        self.start_patch("binding._service", return_value=({"HOME": str(self.directory)}, ["boot", 3, 2]))
        self.assertIsNone(self.check())
        self.attestation.chmod(0o644)
        self.assertIsNone(self.check())

    def test_sdk_argv_rejects_provider_override_and_wrong_resume(self):
        argv = [str(self.binary), "exec", "--experimental-json", "--model", "gpt-model",
                "--cd", str(self.project), "--config", 'model_reasoning_effort="high"', "resume", "thread-a"]
        self.assertTrue(_argv_matches(argv, "gpt-model", self.project, "thread-a"))
        self.assertFalse(_argv_matches(argv, "gpt-model", self.project, "thread-b"))
        self.assertFalse(_argv_matches(argv + ["--config", 'model_provider="other"'],
                                       "gpt-model", self.project, "thread-a"))

    def test_rollout_requires_current_model_meter_and_creator(self):
        stamp = "2026-12-01T00:00:00.000+00:00"
        unix_ms = int(datetime.fromisoformat(stamp).timestamp() * 1000)
        prefix = f"{unix_ms:012x}"
        thread = f"{prefix[:8]}-{prefix[8:]}-7000-8000-000000000000"
        session = Session("app", "codex", "project", "Project", str(self.project),
                          "Session", thread, model="gpt-model", archived=False)
        path = self.home / "sessions" / "2026" / "12" / "01" / f"rollout-fixture-{thread}.jsonl"
        path.parent.mkdir(parents=True)

        def frame(frame_type, **payload):
            return {"timestamp": stamp, "type": frame_type, "payload": payload}

        frames = [
            frame("session_meta", id=thread, cwd=str(self.project), originator="codex_sdk_ts",
                  model_provider="openai", creator_account_id="workspace-a", creator_user_id="user-a"),
            frame("event_msg", type="task_started", turn_id="turn-a"),
            frame("turn_context", turn_id="turn-a", model="gpt-model"),
            frame("event_msg", type="token_count", rate_limits={"limit_id": "codex", "plan_type": "plus"}),
        ]
        path.write_text("".join(json.dumps(item) + "\n" for item in frames))
        args = (self.home, session)
        identity = ("workspace-a", "user-a", "plus")
        self.assertEqual(_rollout_bucket(*args, 0, "turn-a", identity), "codex")
        with self.assertRaisesRegex(_Unverified, "runtime_rollout_identity_unverified"):
            _rollout_bucket(*args, 0, "turn-a", ("workspace-a", "other-user", "plus"))
        with self.assertRaisesRegex(_WaitingForMeter, "runtime_rollout_meter_pending"):
            _rollout_bucket(*args, 1800000000000, "turn-a", identity)
        with self.assertRaisesRegex(_Unverified, "runtime_rollout_turn_changed"):
            _rollout_bucket(*args, 0, "turn-b", identity)
        with path.open("a") as stream:
            stream.write(json.dumps(frame("event_msg", type="task_complete", turn_id="turn-a")) + "\n")
        self.assertEqual(_rollout_bucket(*args, 0, "turn-a", identity), "codex")
        with path.open("a") as stream:
            stream.write(json.dumps(frame("event_msg", type="task_started", turn_id="turn-b")) + "\n")
        with self.assertRaisesRegex(_Unverified, "runtime_rollout_turn_changed"):
            _rollout_bucket(*args, 0, "turn-a", identity)

        # >4 MiB single turn still resolves meter bucket cleanly via bounded backward streaming.
        filler = json.dumps(frame("response_item", opaque="z" * 65536)) + "\n"
        with path.open("w") as stream:
            stream.write(json.dumps(frames[0]) + "\n")
            stream.write(json.dumps(frames[1]) + "\n")
            stream.write(json.dumps(frames[2]) + "\n")
            for _ in range(90):  # ~5.8 MiB > old 4 MiB _rollout_bucket tail
                stream.write(filler)
            stream.write(json.dumps(frames[3]) + "\n")
        self.assertGreater(path.stat().st_size, 5 * 1024 * 1024)
        self.assertEqual(_rollout_bucket(*args, 0, "turn-a", identity), "codex")

        # Mid-file line exceeding _MAX_LINE must fail closed rather than breaking early and accepting prior meter.
        with patch("cloudcli_autoresume.providers.binding._MAX_LINE", 1024):
            with self.assertRaisesRegex(_Unverified, "runtime_rollout_frame_invalid"):
                _rollout_bucket(*args, 0, "turn-a", identity)

        # Turn whose entire scan ceiling consists of post-start response_item lines raises scan-limit error.
        with (
            patch("cloudcli_autoresume.providers.binding._ROLLOUT_READ_LIMIT", 64 * 1024),
            patch("cloudcli_autoresume.providers.binding._ROLLOUT_MAX_SCAN", 128 * 1024),
        ):
            with self.assertRaisesRegex(_Unverified, "runtime_rollout_turn_exceeds_scan_limit"):
                _rollout_bucket(*args, 0, "turn-a", identity)

    def test_capture_reads_meter_after_captured_child_has_exited(self):
        now = time.time()
        uptime = float(Path("/proc/uptime").read_text().split()[0])
        ticks = int(uptime * os.sysconf("SC_CLK_TCK"))
        started_ms = int(now * 1000)
        child = 23
        session = Session(
            "app", "codex", "project", "Project", str(self.project), "Test",
            "018cc251-f400-7000-8000-000000000000", model="gpt-model", running=True, archived=False,
        )
        run = SimpleNamespace(provider="codex", started_ms=started_ms, background_only=False,
                              background_active=False, external=False)
        client = Mock()
        client._running.return_value = {"app": run}
        client._session.return_value = session
        client.session_state.return_value = replace(session, running=False)
        self.start_patch("binding.time.time", return_value=now + 5)
        self.start_patch("binding.time.sleep")
        self.start_patch("binding._children_for_run", return_value=[(child, ticks)])
        process = self.start_patch("binding._process", return_value=(3, ticks))
        self.start_patch("binding.CodexRollout", return_value=SimpleNamespace(latest=lambda _: SimpleNamespace(
            status="running", model=session.model, started_at=now, turn_id="turn-a",
        )))
        meter = self.start_patch("binding._rollout_bucket", side_effect=[
            _WaitingForMeter("runtime_rollout_meter_pending"), "codex", "codex",
        ])
        with patch("cloudcli_autoresume.auth.user_credential", return_value=("fixture", None)):
            with patch("cloudcli_autoresume.cloudcli.CloudCLIClient", return_value=client):
                def final_probe(*_):
                    process.side_effect = FileNotFoundError
                    client._running.return_value = {}
                    return self.response

                with patch("cloudcli_autoresume.providers.codex._run_probe", side_effect=final_probe):
                    result = _capture(self.binding, 3, "app", time.monotonic() + 1)
        self.assertEqual(result["bucket"], "codex")
        self.assertEqual([call.args[3] for call in meter.call_args_list], ["turn-a"] * 3)

    def test_timeout_retains_the_last_validation_failure_when_turn_becomes_idle(self):
        self.start_patch("binding._capture", side_effect=[
            _Unverified("exact_resumed_codex_child_required"),
            _WaitingForRun("awaiting_foreground_codex_run"),
        ])
        self.start_patch("binding.time.monotonic", side_effect=[0, 0.1, 3])
        self.start_patch("binding.time.sleep")
        output = StringIO()
        with redirect_stdout(output):
            self.assertEqual(main(["--service-pid", "3", "--app-id", "app", "--wait-seconds", "2"]), 1)
        self.assertEqual(output.getvalue().strip(), "unverified exact_resumed_codex_child_required")

    def test_verified_browser_node_path_empty_auxiliary_meter_and_deduplicated_binding_alert(self):
        from cloudcli_autoresume.providers.binding import _verified_browser_node_path

        browser_nm = self.directory / ".local/share/cloudcli-browser/runtime/node_modules"
        playwright_dir = browser_nm / "playwright"
        playwright_dir.mkdir(parents=True)
        for parent in (
            self.directory / ".local",
            self.directory / ".local/share",
            self.directory / ".local/share/cloudcli-browser",
            self.directory / ".local/share/cloudcli-browser/runtime",
            browser_nm,
            playwright_dir,
        ):
            parent.chmod(0o700)
        (playwright_dir / "index.js").write_text("module.exports = {};\n")
        (playwright_dir / "package.json").write_text('{"name":"playwright"}\n')
        (playwright_dir / "index.js").chmod(0o600)
        (playwright_dir / "package.json").chmod(0o600)
        self.assertTrue(_verified_browser_node_path(str(browser_nm), str(self.directory)))
        self.assertFalse(_verified_browser_node_path(f"{browser_nm}:", str(self.directory)))
        self.assertFalse(_verified_browser_node_path(f":{browser_nm}", str(self.directory)))
        self.assertFalse(_verified_browser_node_path(".local/share/cloudcli-browser/runtime/node_modules", str(self.directory)))
        self.assertFalse(_verified_browser_node_path("/tmp/untrusted-node-modules", str(self.directory)))
        self.assertFalse(_verified_browser_node_path(f"{browser_nm}:/tmp/extra", str(self.directory)))
        (browser_nm / "unexpected").mkdir()
        self.assertFalse(_verified_browser_node_path(str(browser_nm), str(self.directory)))
        (browser_nm / "unexpected").rmdir()
        browser_nm.chmod(0o755)
        self.assertFalse(_verified_browser_node_path(str(browser_nm), str(self.directory)))
        browser_nm.chmod(0o700)

        # Empty auxiliary `premium` bucket does not invalidate `check_quota` or `_rollout_bucket`.
        response_with_aux = {
            **self.response,
            "rateLimitsByLimitId": {
                "codex": {"limitId": "codex", "planType": "plus"},
                "premium": {"limitId": "premium", "planType": "plus", "primary": None, "secondary": None},
            },
        }
        self.assertEqual(self.binding.check_quota(response_with_aux), self.check())
        response_with_second_effective = {
            **self.response,
            "rateLimitsByLimitId": {
                "codex": {"limitId": "codex", "planType": "plus"},
                "premium": {
                    "limitId": "premium", "planType": "plus",
                    "primary": {"usedPercent": 10, "windowDurationMins": 300, "resetsAt": 9000},
                },
            },
        }
        self.assertIsNone(self.binding.check_quota(response_with_second_effective))

        stamp = "2026-12-01T00:00:00.000+00:00"
        unix_ms = int(datetime.fromisoformat(stamp).timestamp() * 1000)
        prefix = f"{unix_ms:012x}"
        thread = f"{prefix[:8]}-{prefix[8:]}-7000-8000-000000000009"
        session = Session("app", "codex", "project", "Project", str(self.project),
                          "Session", thread, model="gpt-model", archived=False)
        rollout_file = self.home / "sessions" / "2026" / "12" / "01" / f"rollout-aux-{thread}.jsonl"
        rollout_file.parent.mkdir(parents=True, exist_ok=True)
        frames = [
            {"timestamp": stamp, "type": "session_meta", "payload": {
                "id": thread, "cwd": str(self.project), "originator": "codex_sdk_ts",
                "model_provider": "openai", "creator_account_id": "workspace-a", "creator_user_id": "user-a",
            }},
            {"timestamp": stamp, "type": "event_msg", "payload": {"type": "task_started", "turn_id": "turn-aux"}},
            {"timestamp": stamp, "type": "turn_context", "payload": {"turn_id": "turn-aux", "model": "gpt-model"}},
            {"timestamp": stamp, "type": "event_msg", "payload": {
                "type": "token_count",
                "rate_limits": {"limit_id": "codex", "plan_type": "plus", "primary": {"used_percent": 10, "resets_at": 9000}},
            }},
            {"timestamp": stamp, "type": "event_msg", "payload": {
                "type": "token_count",
                "rate_limits": {"limit_id": "premium", "plan_type": None, "primary": None, "secondary": None},
            }},
        ]
        rollout_file.write_text("".join(json.dumps(item) + "\n" for item in frames))
        self.assertEqual(_rollout_bucket(self.home, session, 0, "turn-aux", ("workspace-a", "user-a", "plus")), "codex")

        # Deduplicated WeChat alert when binding becomes invalid in auto mode.
        self.instance_binding()
        self.start_patch("binding._service", side_effect=_Unverified("runtime_environment_override"))
        cfg = Config(codex_auth_file=str(self.auth), codex_binding_file=str(self.attestation),
                     codex_executable=str(self.binary), notification_delay=0)
        store = StateStore(self.directory / "alert-state")
        client = Mock()
        client.poll.side_effect = lambda _: ObservationBatch(discovery={}, events=[], cursors={})
        with (patch.object(app, "_client", return_value=client),
              patch.object(app, "Scheduler", autospec=True) as scheduler,
              patch.object(app, "send_wechat", return_value=True) as webhook):
            scheduler.return_value.refresh_unbound.return_value = None
            app._observe(cfg, store, True, "auto")
            app._observe(cfg, store, True, "auto")
            self.assertEqual(store.read()["discovery"]["codex_instance_binding"], "runtime_environment_override")
            webhook.assert_called_once()
            self.assertIn("Codex 计量绑定失效", webhook.call_args.args[1])
            self.assertIn("环境覆盖（runtime_environment_override）", webhook.call_args.args[1])

    def test_fork_codex_binding_verifies_independently_and_blocks_historical_or_untrusted_reuse(self):
        self.instance_binding()
        fork_root = self.directory / "fork-service"
        app_dir = fork_root / "app"
        codex_dir = app_dir / "dist-server/server/modules/providers/list/codex"
        entry_dir = app_dir / "dist-server/server"
        state_dir = fork_root / "state"
        codex_dir.mkdir(parents=True)
        state_dir.mkdir(parents=True)
        (entry_dir / "index.js").write_text("// fork entry\n")
        (app_dir / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.36.0"}))
        (codex_dir / "codex-cli-path.js").write_text("// resolver\n")
        (codex_dir / "codex-app-server.client.js").write_text(
            "export const clientInfo = { name: 'cloudcli', title: 'CloudCLI', version: '1' };\n"
        )
        (codex_dir / "codex-runtime.provider.js").write_text("// runtime\n")
        (codex_dir / "codex-session-manager.js").write_text("// manager\n")

        fork_env = {
            "HOME": str(self.directory),
            "HOST": "127.0.0.1",
            "PORT": "3102",
            "SERVER_PORT": "3102",
            "CLOUDCLI_STATE_DIR": str(state_dir),
            "DATABASE_PATH": str(state_dir / "auth.db"),
            "CODEX_CLI_PATH": str(self.binary),
        }
        fork_gen = ["boot", 31, 9, _file_version(entry_dir / "index.js")]
        fork_binding_file = self.directory / "fork-codex-binding.json"
        fork_binding = ForkCodexBinding(
            fork_binding_file,
            self.auth,
            str(self.binary),
            fork_root=fork_root,
            official_binding=self.binding,
        )

        def fake_fork_resolver(_env, _pid, f_root, bin_path):
            from cloudcli_autoresume.providers.binding import _fork_codex_instance_facts
            return _fork_codex_instance_facts(f_root, bin_path)

        with (
            patch("cloudcli_autoresume.providers.binding._fork_service", return_value=(fork_env, fork_gen)),
            patch("cloudcli_autoresume.providers.binding._verify_fork_resolver", side_effect=fake_fork_resolver) as v_res,
            patch("cloudcli_autoresume.providers.codex._run_probe", return_value=self.response) as probe,
        ):
            # Before bootstrap, read-only status reports pending refresh without writing.
            self.assertEqual(fork_binding.instance_status(), "fork_codex_binding_pending_refresh")
            self.assertFalse(fork_binding_file.exists())

            # Bootstrap verifies fork runtime + resolver + server meter and shares verified official account_ref.
            status, refreshed_at = fork_binding.check_instance(refresh_timeout=8, persist=True)
            self.assertEqual(status, "verified")
            self.assertIsNotNone(refreshed_at)
            self.assertTrue(fork_binding_file.exists())
            v_res.assert_called_once()
            probe.assert_called_once()
            self.assertTrue(fork_binding.same_verified_account(self.binding))
            self.assertEqual(fork_binding.instance_scope(), self.binding.instance_scope())

            saved = json.loads(fork_binding_file.read_text())
            # Historical turn before bootstrap (e.g., Dec 19 failure) is rejected.
            self.assertIsNone(
                fork_binding.check(
                    "gpt-6.3-astra",
                    project_path=str(self.project),
                    turn_started_at=saved["captured_at"] - 10,
                    creator_matches=lambda a, u: (a, u) == ("workspace-a", "user-a"),
                    reported_bucket="codex",
                    reported_plan="plus",
                )
            )
            # Post-bootstrap turn with fork creator matches.
            self.assertEqual(
                fork_binding.check(
                    "gpt-6.3-astra",
                    project_path=str(self.project),
                    turn_started_at=saved["captured_at"] + 1,
                    creator_matches=lambda a, u: (a, u) == ("workspace-a", "user-a"),
                    reported_bucket="codex",
                    reported_plan="plus",
                ),
                self.binding.instance_scope(),
            )

            # Fork upgrade (v2.36.0 -> v2.37.0 -> v2.42.0 @azrael/cloudcli) triggers re-verification and renews cleanly.
            (app_dir / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.37.0"}))
            self.assertEqual(fork_binding.instance_status(), "fork_codex_runtime_files_changed")
            self.assertEqual(fork_binding.check_instance(refresh_timeout=8, persist=True)[0], "verified")

            (app_dir / "package.json").write_text(json.dumps({"name": "@azrael/cloudcli", "version": "2.42.0"}))
            self.assertEqual(fork_binding.instance_status(), "fork_codex_runtime_files_changed")
            self.assertEqual(fork_binding.check_instance(refresh_timeout=8, persist=True)[0], "verified")

            (app_dir / "package.json").write_text(json.dumps({"name": "other-cli", "version": "2.42.0"}))
            self.assertEqual(
                fork_binding.check_instance(refresh_timeout=8, persist=True)[0],
                "fork_codex_requires_upgraded_fork",
            )
            (app_dir / "package.json").write_text(json.dumps({"name": "@azrael/cloudcli", "version": "2.42.0"}))
            self.assertEqual(fork_binding.check_instance(refresh_timeout=8, persist=True)[0], "verified")

            # Changing CODEX_CLI_PATH in fork process environment across restart triggers re-verification.
            fork_env["CODEX_CLI_PATH"] = ""
            self.assertEqual(fork_binding.instance_status(), "fork_codex_runtime_files_changed")
            self.assertEqual(fork_binding.check_instance(refresh_timeout=8, persist=True)[0], "verified")
            fork_env["CODEX_CLI_PATH"] = str(self.binary)
            self.assertEqual(fork_binding.check_instance(refresh_timeout=8, persist=True)[0], "verified")

            # Tampering with originator clientInfo in fork fails closed.
            (codex_dir / "codex-app-server.client.js").write_text("export const clientInfo = { name: 'other' };\n")
            self.assertEqual(
                fork_binding.check_instance(refresh_timeout=8, persist=True)[0],
                "fork_codex_originator_contract_unverified",
            )

            # Legacy 2.29.1 fork fails closed for fork Codex.
            (codex_dir / "codex-app-server.client.js").write_text("export const clientInfo = { name: 'cloudcli' };\n")
            (app_dir / "package.json").write_text(json.dumps({"name": "cloudcli", "version": "2.29.1"}))
            self.assertEqual(
                fork_binding.check_instance(refresh_timeout=8, persist=True)[0],
                "fork_codex_requires_upgraded_fork",
            )
