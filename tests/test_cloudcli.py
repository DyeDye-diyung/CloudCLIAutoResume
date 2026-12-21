import json
import threading
import time
import unittest
from dataclasses import asdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs, urlsplit

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve

from cloudcli_autoresume.cloudcli import CloudCLIClient, CloudCLIError
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.providers.antigravity import AntigravityAdapter, EVIDENCE_GAPS
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore

_USER_AUTH = "Bearer synthetic-user"
_AGENT_KEY = "synthetic-agent"
_APP_ID = "app/a"
_PROVIDER_ID = "thread/a"
_PROJECT_ID = "project/a"
_PROJECT = {
    "projectId": _PROJECT_ID,
    "path": "/test/project",
    "fullPath": "/test/project",
    "displayName": "Project",
    "isArchived": False,
}


def _success(data):
    return {"success": True, "data": data}


class _Service:
    def __init__(self, *, agent_key=False, fork=False):
        self.requests = []
        self.subscriptions = []
        self.started_ms = None
        self.last_seq = 0
        self.frames = []
        self.processing = True
        self.background = False
        self.can_interrupt = True
        self.reporting = False
        self.orchestration_parent = None
        self.fork = fork
        self.fork_version = "2.36.0"
        self.stream_epoch = "epoch-a"
        self.run_id = "run-a"
        self.replay_after = 0
        self.replay_complete = True
        self.mapped = True
        self.provider = "codex"
        self.provider_id = _PROVIDER_ID
        self.agent_provider_id = _PROVIDER_ID
        self.session_id = _APP_ID
        self.user_id = 1
        self.extra_projects = []
        self.project_detail = _PROJECT
        self.redirect = None
        self.ready = threading.Event()
        self.socket = None
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                path = urlsplit(self.path)
                key = "X-API-Key" if path.path.startswith("/api/agent/") else "Authorization"
                auth = self.headers.get(key)
                expected = _AGENT_KEY if key == "X-API-Key" else _USER_AUTH
                outer.requests.append((path.path, parse_qs(path.query), auth))
                if auth != expected:
                    status, payload = 401, {"error": "do-not-disclose"}
                elif outer.redirect is not None:
                    self.send_response(302)
                    self.send_header("Location", outer.redirect)
                    self.end_headers()
                    return
                else:
                    status, payload = outer.response(path.path)
                body = json.dumps(payload).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        self.ws_server = serve(self.websocket, "127.0.0.1", 0)
        self.ws_thread = threading.Thread(target=self.ws_server.serve_forever, daemon=True)
        self.http_server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, daemon=True)
        self.ws_thread.start()
        self.http_thread.start()
        self.client = CloudCLIClient(
            f"http://127.0.0.1:{self.http_server.server_port}",
            token="synthetic-user",
            agent_key=_AGENT_KEY if agent_key else None,
            timeout=1,
            discovery_interval=30,
            antigravity_fork=fork,
        )
        self.client._ws_url = f"ws://127.0.0.1:{self.ws_server.socket.getsockname()[1]}/ws"

    def close(self):
        self.client.close()
        self.http_server.shutdown()
        self.http_server.server_close()
        self.ws_server.shutdown()
        self.ws_server.socket.close()
        self.http_thread.join()
        self.ws_thread.join()

    def response(self, path):
        if path == "/api/auth/user":
            return 200, {"user": {"id": self.user_id, "username": "do-not-disclose"}}
        if path == "/api/projects":
            return 200, [
                {
                    **_PROJECT,
                    "sessions": [{"id": "other", "provider": "claude"}],
                    "sessionMeta": {"hasMore": True, "total": 2},
                },
                *self.extra_projects,
            ]
        if path == "/health":
            return 200, {"status": "ok", "version": self.fork_version if self.fork else "1.37.13"}
        if path == "/api/projects/project%2Fa/sessions":
            row = {"id": _APP_ID, "provider": self.provider}
            if self.orchestration_parent:
                row["orchestrationParentSessionId"] = self.orchestration_parent
            return 200, {
                "projectId": _PROJECT_ID,
                "sessions": [row],
                "sessionMeta": {"hasMore": False, "total": 2},
            }
        if path == "/api/providers/sessions/running":
            sessions = []
            if self.started_ms is not None and (self.processing or self.background):
                session = {
                    "sessionId": _APP_ID,
                    "provider": self.provider,
                    "startedAt": self.started_ms,
                    "lastSeq": self.last_seq,
                }
                if not self.can_interrupt:
                    session["canInterrupt"] = False
                if self.reporting:
                    session["reporting"] = True
                if self.background:
                    session["tasks"] = [{"privateDetail": "do-not-disclose"}]
                    if not self.processing:
                        session.update(background=True, canInterrupt=False)
                if self.fork and self.processing and self.can_interrupt and self.run_id is not None:
                    session["runId"] = self.run_id
                sessions.append(session)
            return 200, _success({"sessions": sessions})
        if path == "/api/providers/sessions/app%2Fa":
            return 200, _success(
                {
                    "sessionId": self.session_id,
                    "provider": self.provider,
                    "summary": "Synthetic session",
                    "project": self.project_detail,
                    "isArchived": False,
                }
            )
        if path == "/api/providers/sessions/app%2Fa/provider-id":
            if not self.mapped:
                return 409, {"error": "do-not-disclose"}
            return 200, _success({"sessionId": self.provider_id})
        if path == "/api/providers/codex/sessions/app%2Fa/active-model":
            return 200, _success(
                {
                    "sessionId": _APP_ID,
                    "provider": self.provider,
                    "model": "synthetic-model",
                    "source": "session",
                    "effort": "medium",
                    "permissionMode": "acceptEdits",
                }
            )
        if path == "/api/agent/capabilities":
            return 200, {"sessionStatus": True, "permissionModes": {}, "unattended": True}
        if path == "/api/agent/sessions/app%2Fa":
            return 200, {
                "sessionId": _APP_ID,
                "provider": self.provider,
                "providerSessionId": self.agent_provider_id,
                "processing": self.processing and self.started_ms is not None,
            }
        return 404, {"error": "do-not-disclose"}

    def websocket(self, socket):
        if socket.request.path != "/ws" or socket.request.headers.get("Authorization") != _USER_AUTH:
            socket.close(code=1008)
            return
        self.socket = socket
        try:
            for message in socket:
                for target in json.loads(message)["sessions"]:
                    self.subscriptions.append((json.loads(message)["type"], target))
                    after = target["lastSeq"]
                    fork_fields = {}
                    if self.fork:
                        if target.get("replayScope") == "current_run":
                            after = self.replay_after
                            fork_fields["replayAfterSeq"] = after
                        fork_fields.update(
                            activeRunId=self.run_id, streamEpoch=self.stream_epoch,
                            stale=target.get("streamEpoch", self.stream_epoch) != self.stream_epoch,
                            replayCompleteForCurrentRun=self.replay_complete,
                            backgroundTasks=[] if not self.background else [{}],
                            backgroundWorkPending=self.background,
                        )
                    socket.send(
                        json.dumps(
                            {
                                "kind": "chat_subscribed",
                                "sessionId": target["sessionId"],
                                "lastSeq": self.last_seq,
                                "isProcessing": self.processing,
                                "pendingPermissions": [],
                                **fork_fields,
                            }
                        )
                    )
                    if self.processing:
                        for frame in self.frames:
                            if frame["seq"] > after:
                                socket.send(json.dumps(frame))
                self.ready.set()
        except ConnectionClosed:
            pass
        finally:
            if self.socket is socket:
                self.socket = None

    def frame(self, seq, kind="assistant_message", **metadata):
        return {
            "sessionId": _APP_ID,
            "seq": seq,
            "kind": kind,
            "provider": self.provider,
            "content": "do-not-disclose",
            **({"streamEpoch": self.stream_epoch} if self.fork else {}),
            **metadata,
        }

    def complete(self, seq, *, aborted=False, success=False):
        return self.frame(
            seq,
            "complete",
            aborted=aborted,
            success=success,
            exitCode=int(not success),
            actualSessionId=_APP_ID,
        )

    def start_after(self, batch, seq=0):
        self.started_ms = batch.cursors["baseline_ms"] + 1
        self.last_seq = seq


class CloudCLITest(unittest.TestCase):
    def service(self, *, agent_key=False, fork=False):
        service = _Service(agent_key=agent_key, fork=fork)
        self.addCleanup(service.close)
        return service

    def test_fork_observes_its_run_and_never_subscribes_to_shared_codex(self):
        fork = self.service(fork=True)
        first = fork.client.poll({})
        # 1. External mirror Codex runs (canInterrupt=False / no runId) and reporting/worker runs are ignored.
        fork.can_interrupt = False
        fork.start_after(first, seq=42)
        shared = fork.client.poll(first.cursors)
        self.assertEqual(shared.discovery["running_by_provider"], {"codex": 1})
        self.assertEqual(shared.events, [])
        self.assertEqual(fork.subscriptions, [])

        # 2. Foreground Codex runs owned by the fork (with runId) ARE observed with active-model settings.
        fork.can_interrupt = True
        fork.started_ms += 1
        fork.replay_after = 40
        fork.frames = [fork.frame(41), fork.complete(42)]
        codex_batch = fork.client.poll(shared.cursors)
        self.assertEqual([event.kind for event in codex_batch.events], ["started", "failed"])
        self.assertEqual(codex_batch.events[-1].session.provider, "codex")
        self.assertEqual(codex_batch.events[-1].session.model, "synthetic-model")
        self.assertEqual(codex_batch.events[-1].session.effort, "medium")
        self.assertEqual(codex_batch.events[-1].session.permission_mode, "acceptEdits")
        self.assertEqual(codex_batch.events[-1].run_id, fork.run_id)
        self.assertAlmostEqual(codex_batch.events[-1].started_at, fork.started_ms / 1000.0, places=3)

        # 3. Foreground Antigravity runs continue to observe and still reject generic CloudCLIClient.send_resume.
        fork.client.close()
        fork.subscriptions.clear()
        fork.provider = "antigravity"
        fork.run_id = "run-agy"
        fork.started_ms += 1
        fork.client._next_discovery = 0
        fork.replay_after = 40
        fork.frames = [fork.frame(40, "error"), fork.frame(41), fork.complete(42)]
        batch = fork.client.poll(codex_batch.cursors)
        self.assertEqual([event.kind for event in batch.events], ["started", "failed"])
        self.assertTrue(batch.events[-1].coverage_complete)
        self.assertEqual(batch.events[-1].run_id, fork.run_id)
        self.assertEqual(batch.events[-1].session.provider_id, _PROVIDER_ID)
        self.assertEqual(fork.subscriptions[0][1]["replayScope"], "current_run")
        self.assertEqual(batch.events[-1].session.title, _APP_ID)
        with TemporaryDirectory() as directory:
            store = StateStore(Path(directory))
            scheduler = Scheduler(store, Config(), {"antigravity": AntigravityAdapter(fork.client)},
                                  fork.client.session_state)
            scheduler.record_observations(batch)
            scheduler.record_observations(batch)
            tasks = list(store.read()["tasks"].values())
            self.assertEqual(len(tasks), 1)
            self.assertEqual(tasks[0]["status"], "observed")
            self.assertEqual(tasks[0]["reason"], EVIDENCE_GAPS[0])
            self.assertIsNone(tasks[0]["turn_id"])
            self.assertNotIn("do-not-disclose", store.path.read_text())
            self.assertEqual(fork.client.send_resume(batch.events[-1].session, "synthetic").status, "not_sent")

    def test_fork_reconnect_uses_epoch_and_original_run_watermark(self):
        fork = self.service(fork=True)
        fork.provider = "antigravity"
        first = fork.client.poll({})
        fork.start_after(first, seq=10)
        fork.replay_after = 9
        fork.frames = [fork.frame(10)]
        active = fork.client.poll(first.cursors)
        self.assertEqual(active.cursors["runs"][_APP_ID]["last_seq"], 10)
        fork.client.close()
        fork.frames = [fork.frame(10), fork.frame(11, "permission_request"), fork.complete(12, aborted=True)]
        fork.last_seq = 12
        batch = fork.client.poll(active.cursors)
        self.assertEqual(fork.subscriptions[-1][1],
                         {"sessionId": _APP_ID, "lastSeq": 10, "streamEpoch": fork.stream_epoch})
        self.assertEqual([event.kind for event in batch.events], ["approval", "cancelled"])
        self.assertTrue(batch.events[-1].coverage_complete)

    def test_fork_discards_epoch_mismatch_and_marks_incomplete_background_replay(self):
        fork = self.service(fork=True)
        fork.provider = "antigravity"
        first = fork.client.poll({})
        fork.start_after(first, seq=1)
        fork.frames = [fork.frame(1)]
        active = fork.client.poll(first.cursors)
        fork.client.close()
        fork.stream_epoch = "epoch-b"
        fork.last_seq = 2
        fork.frames = [fork.complete(2)]
        gap = fork.client.poll(active.cursors)
        self.assertEqual([event.kind for event in gap.events], ["observed"])
        self.assertFalse(gap.events[0].coverage_complete)
        fork.client.close()
        fork.run_id = "run-b"
        fork.started_ms += 1
        fork.replay_after = 2
        fork.last_seq = 3
        fork.frames = [fork.complete(3)]
        fork.background = True
        fork.replay_complete = False
        updated = fork.client.poll(gap.cursors)
        self.assertFalse(updated.events[-1].coverage_complete)
        self.assertTrue(updated.events[-1].session.background_active)

    def test_project_pagination_and_empty_baseline(self):
        service = self.service()
        first = service.client.poll({})
        self.assertEqual(first.cursors["runs"], {})
        self.assertGreater(first.cursors["baseline_ms"], 0)
        self.assertEqual(first.events, [])
        self.assertEqual(first.discovery["projects"], 1)
        self.assertEqual(first.discovery["sessions"], 2)
        self.assertEqual(
            [request for request in service.requests if request[0].startswith("/api/projects")],
            [
                ("/api/projects", {"skipSynchronization": ["1"], "sessionsLimit": ["100"]}, _USER_AUTH),
                ("/api/projects/project%2Fa/sessions", {"limit": ["100"], "offset": ["1"]}, _USER_AUTH),
            ],
        )
        service.start_after(first)
        second = service.client.poll(first.cursors)
        self.assertEqual([event.kind for event in second.events], ["started"])
        self.assertEqual(service.subscriptions, [("chat.subscribe", {"sessionId": _APP_ID, "lastSeq": 0})])

    def test_discovery_refresh_finds_new_project_and_rejects_wrong_mapping(self):
        service = self.service()
        baseline = service.client.poll({})
        service.extra_projects = [{
            "projectId": "new-project", "path": "/test/new-project",
            "sessions": [{"id": "new-session", "provider": "codex"}],
            "sessionMeta": {"hasMore": False, "total": 1},
        }]
        service.client._next_discovery = 0
        after = service.client.poll(baseline.cursors)
        self.assertEqual(after.discovery["projects"], 2)
        self.assertEqual(after.discovery["sessions"], 3)
        service.project_detail = {**_PROJECT, "projectId": "new-project",
                                  "path": "/test/new-project", "fullPath": "/test/new-project"}
        with self.assertRaisesRegex(CloudCLIError, "disagrees with discovery"):
            service.client.session_state(_APP_ID)

    def test_cursor_is_bound_to_authenticated_user_and_endpoint(self):
        service = self.service()
        cursor = service.client.poll({}).cursors
        self.assertNotIn("do-not-disclose", repr(cursor))
        for replacement in ({"origin": "http://127.0.0.1:1"}, {"user_id": 91}):
            with self.assertRaisesRegex(CloudCLIError, "another origin or user"):
                service.client.poll({**cursor, **replacement})

    def test_native_ws_to_persistent_observation_needs_structured_evidence(self):
        service = self.service()
        with TemporaryDirectory() as temporary:
            store = StateStore(Path(temporary))
            observer = Scheduler(store, Config(), {"codex": CodexAdapter()}, service.client.session_state)
            first = service.client.poll({})
            observer.record_observations(first)
            service.start_after(first, seq=2)
            service.frames = [service.frame(1, "error", errorCode="usageLimitExceeded"), service.complete(2)]
            observer.record_observations(service.client.poll(store.read()["cursors"]))
            observer.tick()
            state = store.read()
        self.assertEqual([task["status"] for task in state["tasks"].values()], ["observed"])
        self.assertEqual(state["notification_outbox"], {})
        self.assertNotIn("do-not-disclose", json.dumps(state))

    def test_exact_session_settings_and_agent_key_separation(self):
        service = self.service(agent_key=True)
        self.assertTrue(service.client.check()["agent_status_available"])
        session = service.client.session_state(_APP_ID)
        self.assertEqual(session.provider_id, _PROVIDER_ID)
        self.assertEqual(session.project_path, _PROJECT["path"])
        self.assertEqual(session.model, "synthetic-model")
        self.assertEqual(session.effort, "medium")
        self.assertFalse(session.settings_verified)
        self.assertIsNone(session.latest_turn_id)
        self.assertIsNone(session.effective_options)
        self.assertFalse(session.running)
        self.assertTrue(all(
            auth == (_AGENT_KEY if path.startswith("/api/agent/") else _USER_AUTH)
            for path, _, auth in service.requests
        ))

        service.agent_provider_id = "different"
        with self.assertRaisesRegex(CloudCLIError, "conflicting Agent session mapping"):
            service.client.session_state(_APP_ID)
        service.mapped = False
        service.agent_provider_id = None
        self.assertIsNone(service.client.session_state(_APP_ID).provider_id)
        service.session_id = _PROVIDER_ID
        with self.assertRaisesRegex(CloudCLIError, "different app session ID"):
            service.client.session_state(_APP_ID)

    def test_existing_run_baselines_without_replay_and_resumes_from_cursor(self):
        service = self.service()
        service.started_ms = int(time.time() * 1000)
        service.last_seq = 2
        service.frames = [service.frame(1, "error"), service.frame(2)]
        first = service.client.poll({})
        self.assertEqual(first.events, [])
        self.assertGreater(service.subscriptions[0][1]["lastSeq"], service.last_seq)
        self.assertEqual(first.cursors["runs"][_APP_ID]["last_seq"], 2)
        self.assertFalse(first.cursors["runs"][_APP_ID]["coverage"])

        service.client.close()
        service.last_seq = 4
        service.frames.extend([service.frame(3, "error"), service.complete(4)])
        second = service.client.poll(first.cursors)
        self.assertEqual(service.subscriptions[-1][1]["lastSeq"], 2)
        self.assertEqual([event.kind for event in second.events], ["observed", "failed"])
        self.assertFalse(second.events[-1].confirmed)
        self.assertFalse(second.events[-1].coverage_complete)
        self.assertIsNone(second.events[-1].error_code)
        self.assertIsNone(second.events[-1].turn_id)
        self.assertNotIn("do-not-disclose", repr(asdict(second.events[-1])) + repr(second.cursors))

    def test_reconnect_contiguous_and_truncated_replay(self):
        service = self.service()
        first = service.client.poll({})
        service.start_after(first, 1)
        service.frames = [service.frame(1)]
        second = service.client.poll(first.cursors)
        self.assertTrue(second.events[0].coverage_complete)

        service.client.close()
        service.last_seq = 2
        service.frames.append(service.frame(2))
        third = service.client.poll(second.cursors)
        self.assertEqual(service.subscriptions[-1][1]["lastSeq"], 1)
        self.assertTrue(third.cursors["runs"][_APP_ID]["coverage"])
        self.assertEqual(third.events, [])

        service.client.close()
        service.last_seq = 5
        service.frames = [service.complete(5)]
        fourth = service.client.poll(third.cursors)
        self.assertEqual(service.subscriptions[-1][1]["lastSeq"], 2)
        self.assertEqual([event.kind for event in fourth.events], ["observed", "failed"])
        self.assertFalse(fourth.events[-1].coverage_complete)
        self.assertEqual(fourth.discovery["coverage_gaps"], 1)

    def test_terminal_frame_received_before_run_disappears(self):
        service = self.service()
        baseline = service.client.poll({})
        service.start_after(baseline)
        active = service.client.poll(baseline.cursors)
        self.assertTrue(service.ready.is_set())

        service.processing = False
        service.socket.send(json.dumps(service.complete(1, aborted=True)))
        # A following ping/pong ensures the client reader received the frame.
        self.assertTrue(service.socket.ping().wait(1))
        result = service.client.poll(active.cursors)
        self.assertEqual([event.kind for event in result.events], ["cancelled"])
        self.assertEqual(result.cursors["runs"], {})

    def test_disappearance_is_a_gap_without_claiming_the_outcome(self):
        service = self.service()
        baseline = service.client.poll({})
        service.start_after(baseline)
        active = service.client.poll(baseline.cursors)
        service.client.close()

        service.processing = False
        service.background = True
        result = service.client.poll(active.cursors)
        self.assertEqual([event.kind for event in result.events], ["observed"])
        self.assertEqual(result.cursors["runs"], {})
        self.assertTrue(result.events[0].session.background_active)
        self.assertFalse(result.events[0].session.running)
        self.assertEqual(len(service.subscriptions), 1)

    def test_other_provider_observes_only_normalized_terminal_metadata(self):
        service = self.service()
        service.provider = "opencode"
        baseline = service.client.poll({})
        self.assertEqual(baseline.discovery["providers"], ["claude", "opencode"])
        self.assertEqual(baseline.discovery["sessions_by_provider"], {"claude": 1, "opencode": 1})
        service.start_after(baseline, 1)
        service.frames = [service.complete(1, success=True)]
        active = service.client.poll(baseline.cursors)
        self.assertEqual([event.kind for event in active.events], ["started", "completed"])
        self.assertEqual(active.events[-1].session.provider, "opencode")
        self.assertFalse(active.events[-1].confirmed)
        self.assertIsNone(active.events[-1].session.model)
        self.assertEqual(active.discovery["running_by_provider"], {"opencode": 1})
        self.assertFalse(any(path.endswith("/active-model") for path, _, _ in service.requests))

    def test_auth_failures_are_sanitized_and_redirects_are_blocked(self):
        service = self.service()
        url = f"http://127.0.0.1:{service.http_server.server_port}"
        unauthenticated = CloudCLIClient(url)
        with self.assertRaises(CloudCLIError) as error:
            unauthenticated.check()
        self.assertEqual(error.exception.status, 401)
        self.assertNotIn("do-not-disclose", str(error.exception))

        service.redirect = url + "/another-origin"
        with self.assertRaises(CloudCLIError) as error:
            service.client.check()
        self.assertEqual(error.exception.status, 302)
        self.assertNotIn("/another-origin", [path for path, _, _ in service.requests])

    def test_fork_external_engine_turn_without_run_id_does_not_fail_running_parse(self):
        from unittest.mock import patch

        fork = self.service(fork=True)
        with patch.object(fork.client, "_data", return_value={
            "sessions": [{
                "sessionId": _APP_ID,
                "provider": "antigravity",
                "startedAt": 1000,
                "lastSeq": 0,
                "canInterrupt": False,
            }],
        }):
            running, recent = fork.client._running_snapshot()
        self.assertTrue(running[_APP_ID].external)
        self.assertIsNone(running[_APP_ID].registry_id)
        self.assertEqual(recent, {})


if __name__ == "__main__":
    unittest.main()
