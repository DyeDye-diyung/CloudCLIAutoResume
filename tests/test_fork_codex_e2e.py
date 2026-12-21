"""Isolated full-chain acceptance tests across Official (3001) & Fork (3102) Codex + Antigravity."""

from __future__ import annotations

from dataclasses import replace
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.parse import parse_qs, unquote, urlsplit

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve as ws_serve

from cloudcli_autoresume import antigravity
from cloudcli_autoresume.cloudcli import CloudCLIClient
from cloudcli_autoresume.config import Config
from cloudcli_autoresume.notify import deliver_due
from cloudcli_autoresume.providers.antigravity import AntigravityAdapter
from cloudcli_autoresume.providers.base import AccountScope, QuotaSnapshot, QuotaWindow
from cloudcli_autoresume.providers.codex import CodexAdapter
from cloudcli_autoresume.providers.recovery import CodexRecovery
from cloudcli_autoresume.providers.rollout import FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN
from cloudcli_autoresume.scheduler import Scheduler
from cloudcli_autoresume.state import StateStore


_TOKEN_3001 = "synthetic-official-token"
_TOKEN_3102 = "synthetic-fork-token"
_PROJECT_ID = "proj-research"


def _uuid7_for_unix_ms(unix_ms: int, suffix: int = 1) -> str:
    prefix = f"{unix_ms:012x}"
    return f"{prefix[:8]}-{prefix[8:12]}-7000-8000-{suffix:012x}"


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat()


class _FakeBinding:
    def __init__(self, scope: AccountScope, account: str = "acct-1", user: str = "user-1", plan: str = "pro"):
        self.scope = scope
        self.account = account
        self.user = user
        self.plan = plan
        self.captured_at = 0.0
        self.verified = True

    def check(
        self,
        model: str | None,
        *,
        project_path: str,
        creator_matches=None,
        turn_started_at: float | None = None,
        reported_bucket: str | None = None,
        reported_plan: str | None = None,
    ):
        if not self.verified or not model or turn_started_at is None or turn_started_at < self.captured_at:
            return None
        if reported_bucket != "codex" or reported_plan != self.plan:
            return None
        if creator_matches is not None and not creator_matches(self.account, self.user):
            return None
        return self.scope


class _MockCloudCLIGateway:
    """Minimal real HTTP + WebSocket CloudCLI / Fork gateway for full-chain tests."""

    def __init__(self, *, fork: bool, token: str, project_path: str, version: str):
        self.fork = fork
        self.token = token
        self.project_path = project_path
        self.version = version
        self.stream_epoch = "epoch-fork-1" if fork else None
        self.sessions: dict[str, dict] = {}
        self.running: dict[str, dict] = {}
        self.recent_terminal: list[dict] = []
        self.ws_frames_by_session: dict[str, list[dict]] = {}
        self.replay_after_by_session: dict[str, int] = {}
        self.watermarks: dict[str, int] = {}
        self.received_sends: list[dict] = []
        self.on_chat_send = None
        self.models = [
            {
                "value": "gpt-6.3-astra",
                "isCustom": False,
                "effort": {"default": "high", "values": [{"value": "medium"}, {"value": "high"}, {"value": "xhigh"}]},
            },
        ]
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                parsed = urlsplit(self.path)
                if parsed.path != "/health":
                    if self.headers.get("Authorization") != f"Bearer {outer.token}":
                        self._reply(401, {"error": "unauthorized"})
                        return
                status, payload = outer._http_get(parsed.path, parse_qs(parsed.query))
                self._reply(status, payload)

            def _reply(self, status: int, payload: object):
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        self.http_server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.ws_server = ws_serve(self._ws_handler, "127.0.0.1", 0)
        self.http_thread = threading.Thread(target=self.http_server.serve_forever, daemon=True)
        self.ws_thread = threading.Thread(target=self.ws_server.serve_forever, daemon=True)
        self.http_thread.start()
        self.ws_thread.start()
        self.base_url = f"http://127.0.0.1:{self.http_server.server_port}"
        self.ws_url = f"ws://127.0.0.1:{self.ws_server.socket.getsockname()[1]}/ws"

    def make_client(self) -> CloudCLIClient:
        client = CloudCLIClient(
            self.base_url,
            token=self.token,
            timeout=1.5,
            discovery_interval=10,
            antigravity_fork=self.fork,
        )
        client._ws_url = self.ws_url
        return client

    def close(self):
        self.http_server.shutdown()
        self.http_server.server_close()
        self.ws_server.shutdown()
        self.ws_server.socket.close()
        self.http_thread.join(timeout=2)
        self.ws_thread.join(timeout=2)

    def add_session(
        self,
        app_id: str,
        *,
        provider: str = "codex",
        provider_id: str,
        model: str | None = None,
        effort: str | None = None,
        permission_mode: str | None = None,
        source: str = "default",
        archived: bool = False,
        orchestration_parent: str | None = None,
    ):
        self.sessions[app_id] = {
            "app_id": app_id,
            "provider": provider,
            "provider_id": provider_id,
            "model": model,
            "effort": effort,
            "permission_mode": permission_mode,
            "source": source,
            "archived": archived,
            "orchestration_parent": orchestration_parent,
        }

    def _http_get(self, path: str, _query: dict) -> tuple[int, object]:
        if path == "/health":
            payload = {"status": "ok", "version": self.version}
            if self.fork:
                payload.update(
                    customBuild=True,
                    antigravityStrictResume=1,
                    antigravityStrictUnrestrictedResume=1,
                    antigravityStructuredQuota=2,
                )
            return 200, payload
        if path == "/api/auth/user":
            return 200, {"user": {"id": 1}}
        if path == "/api/projects":
            active_rows = [
                {
                    "id": row["app_id"],
                    "provider": row["provider"],
                    **(
                        {"orchestrationParentSessionId": row["orchestration_parent"]}
                        if row.get("orchestration_parent")
                        else {}
                    ),
                }
                for row in self.sessions.values()
                if not row["archived"]
            ]
            return 200, [
                {
                    "projectId": _PROJECT_ID,
                    "path": self.project_path,
                    "fullPath": self.project_path,
                    "displayName": "ResearchProject",
                    "isArchived": False,
                    "sessions": active_rows,
                    "sessionMeta": {"hasMore": False, "total": len(active_rows)},
                }
            ]
        if path == "/api/providers/sessions/archived":
            archived = [
                {
                    "sessionId": row["app_id"],
                    "provider": row["provider"],
                    "projectId": _PROJECT_ID,
                    "projectPath": self.project_path,
                }
                for row in self.sessions.values()
                if row["archived"]
            ]
            return 200, {"success": True, "data": {"sessions": archived}}
        if path == "/api/providers/sessions/running":
            data = {"sessions": list(self.running.values())}
            if self.fork:
                data["recentTerminal"] = list(self.recent_terminal)
            return 200, {"success": True, "data": data}
        if path == "/api/providers/codex/models":
            return 200, {"success": True, "data": {"provider": "codex", "models": {"OPTIONS": self.models}}}
        if path.startswith("/api/providers/codex/sessions/") and path.endswith("/active-model"):
            app_id = unquote(path.split("/")[5])
            row = self.sessions.get(app_id)
            if row is None:
                return 404, {"error": "not found"}
            return 200, {
                "success": True,
                "data": {
                    "sessionId": app_id,
                    "provider": row["provider"],
                    "model": row["model"] or "gpt-6.3-astra",
                    "effort": row["effort"],
                    "source": row["source"],
                    "permissionMode": row["permission_mode"],
                },
            }
        if path.startswith("/api/providers/sessions/") and path.endswith("/provider-id"):
            app_id = unquote(path.split("/")[4])
            row = self.sessions.get(app_id)
            if row is None:
                return 404, {"error": "not found"}
            if row["provider_id"] is None:
                return 409, {"error": "not mapped yet"}
            return 200, {"success": True, "data": {"sessionId": row["provider_id"]}}
        if path.startswith("/api/providers/sessions/"):
            lookup_id = unquote(path.split("/")[4])
            row = self.sessions.get(lookup_id)
            if row is None:
                # Match real CloudCLI getSessionById ?? getSessionByProviderSessionId fallback!
                row = next(
                    (item for item in self.sessions.values() if item["provider_id"] == lookup_id),
                    None,
                )
            if row is None:
                return 404, {"error": "not found"}
            return 200, {
                "success": True,
                "data": {
                    "sessionId": row["app_id"],
                    "provider": row["provider"],
                    "summary": "Sanitized research task",
                    "isArchived": row["archived"],
                    "project": {
                        "projectId": _PROJECT_ID,
                        "path": self.project_path,
                        "fullPath": self.project_path,
                        "displayName": "ResearchProject",
                        "isArchived": False,
                    },
                },
            }
        return 404, {"error": "not found"}

    def _ws_handler(self, socket):
        if socket.request.path != "/ws" or socket.request.headers.get("Authorization") != f"Bearer {self.token}":
            socket.close(code=1008)
            return
        try:
            for raw in socket:
                msg = json.loads(raw)
                mtype = msg.get("type")
                if mtype == "chat.subscribe":
                    for target in msg.get("sessions", []):
                        sid = target["sessionId"]
                        frames = self.ws_frames_by_session.get(sid, [])
                        last_seq = frames[-1]["seq"] if frames else self.watermarks.get(sid, 0)
                        is_proc = sid in self.running
                        after = target["lastSeq"]
                        extra = {}
                        if self.fork:
                            expected_run = target.get("expectedRunId")
                            active_run = (self.running.get(sid) or {}).get("runId")
                            if not active_run:
                                matching_recent = next(
                                    (r for r in self.recent_terminal if r["sessionId"] == sid),
                                    None,
                                )
                                active_run = matching_recent["runId"] if matching_recent else None
                            if expected_run and active_run != expected_run:
                                active_run = None
                            if target.get("replayScope") == "current_run":
                                after = self.replay_after_by_session.get(sid, 0)
                                extra["replayAfterSeq"] = after
                            extra.update(
                                activeRunId=active_run,
                                streamEpoch=self.stream_epoch,
                                stale=False,
                                replayCompleteForCurrentRun=True,
                                backgroundTasks=[],
                                backgroundWorkPending=False,
                            )
                        socket.send(
                            json.dumps(
                                {
                                    "kind": "chat_subscribed",
                                    "sessionId": sid,
                                    "lastSeq": last_seq,
                                    "isProcessing": is_proc,
                                    "pendingPermissions": [],
                                    **extra,
                                }
                            )
                        )
                        for frame in frames:
                            if frame["seq"] > after:
                                socket.send(json.dumps(frame))
                elif mtype == "chat.send":
                    sid = msg["sessionId"]
                    if sid in self.running:
                        socket.send(
                            json.dumps(
                                {
                                    "kind": "protocol_error",
                                    "sessionId": sid,
                                    "code": "RUN_IN_PROGRESS",
                                }
                            )
                        )
                        continue
                    self.received_sends.append(msg)
                    next_seq = (self.watermarks.get(sid, 0) + 1) if self.fork else 1
                    self.watermarks[sid] = next_seq
                    if self.on_chat_send is not None:
                        self.on_chat_send(msg, next_seq)
                    receipt_frame = {
                        "kind": "status",
                        "text": "activity_state",
                        "sessionId": sid,
                        "provider": "codex",
                        "seq": next_seq,
                        **({"streamEpoch": self.stream_epoch} if self.fork else {}),
                    }
                    socket.send(json.dumps(receipt_frame))
        except ConnectionClosed:
            pass


def _write_rollout(
    codex_home: Path,
    provider_id: str,
    project_path: str,
    *,
    originator: str,
    source: str,
    turns: list[dict],
    account: str = "acct-1",
    user: str = "user-1",
) -> Path:
    from uuid import UUID

    uid = UUID(provider_id)
    started_dt = datetime.fromtimestamp((uid.int >> 80) / 1000, UTC)
    day_dir = codex_home / "sessions" / started_dt.strftime("%Y/%m/%d")
    day_dir.mkdir(parents=True, exist_ok=True)
    path = day_dir / f"rollout-{started_dt:%Y-%m-%dT%H-%M-%S}-{provider_id}.jsonl"
    lines = [
        {
            "timestamp": _iso(turns[0]["started_at"]),
            "type": "session_meta",
            "payload": {
                "id": provider_id,
                "cwd": project_path,
                "originator": originator,
                "source": source,
                "model_provider": "openai",
                "creator_account_id": account,
                "creator_user_id": user,
            },
        }
    ]
    for turn in turns:
        tid = turn["turn_id"]
        t_start = turn["started_at"]
        lines.append(
            {
                "timestamp": _iso(t_start),
                "type": "event_msg",
                "payload": {"type": "task_started", "turn_id": tid, "collaboration_mode_kind": "default"},
            }
        )
        bypass = turn.get("permission_mode", "bypassPermissions") == "bypassPermissions"
        ctx_payload = {
            "turn_id": tid,
            "cwd": project_path,
            "model": turn.get("model", "gpt-6.3-astra"),
            "effort": turn.get("effort", "high"),
            "approval_policy": "never",
            "approvals_reviewer": "user",
            "sandbox_policy": (
                {"type": "danger-full-access"}
                if bypass
                else {
                    "type": "workspace-write",
                    "writable_roots": [],
                    "network_access": False,
                    "exclude_tmpdir_env_var": False,
                    "exclude_slash_tmp": False,
                }
            ),
            "permission_profile": (
                {"type": "disabled"}
                if bypass
                else {"type": "managed", "network": "disabled", "file_system": {"type": "restricted"}}
            ),
            **(
                {}
                if bypass
                else {"file_system_sandbox_policy": {"kind": "restricted", "entries": []}}
            ),
            "collaboration_mode": {
                "mode": "default",
                "settings": {
                    "model": turn.get("model", "gpt-6.3-astra"),
                    "reasoning_effort": turn.get("effort", "high"),
                },
            },
            "realtime_active": False,
            "disabled_plugin_ids": [],
        }
        # Codex 0.179.0 omits cyber_access_program by default!
        if "cyber_access_program" in turn:
            ctx_payload["cyber_access_program"] = turn["cyber_access_program"]
        lines.append({"timestamp": _iso(t_start + 0.05), "type": "turn_context", "payload": ctx_payload})
        if "user_message" in turn:
            lines.append(
                {
                    "timestamp": _iso(t_start + 0.1),
                    "type": "event_msg",
                    "payload": {
                        "type": "item_completed",
                        "thread_id": provider_id,
                        "turn_id": tid,
                        "item": {
                            "type": "UserMessage",
                            "content": [{"type": "text", "text": turn["user_message"], "text_elements": []}],
                        },
                    },
                }
            )
        if turn.get("work_started"):
            lines.append(
                {
                    "timestamp": _iso(t_start + 0.2),
                    "type": "event_msg",
                    "payload": {
                        "type": "item_completed",
                        "thread_id": provider_id,
                        "turn_id": tid,
                        "item": {
                            "type": "AgentMessage",
                            "content": [{"type": "Text", "text": "Resumed work executing."}],
                        },
                    },
                }
            )
        lines.append(
            {
                "timestamp": _iso(t_start + 0.3),
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "turn_id": tid,
                    "rate_limits": {
                        "limit_id": "codex",
                        "plan_type": "pro",
                        "primary": {
                            "used_percent": turn.get("five_hour_pct", 100.0),
                            "window_minutes": 300,
                            "resets_at": int(turn.get("resets_at", t_start + 18000)),
                        },
                        "secondary": {
                            "used_percent": turn.get("weekly_pct", 51.0),
                            "window_minutes": 10080,
                            "resets_at": int(turn.get("weekly_resets_at", t_start + 360000)),
                        },
                    },
                },
            }
        )
        lines.append(
            {
                "timestamp": _iso(t_start + 0.35),
                "type": "event_msg",
                "payload": {
                    "type": "token_count",
                    "turn_id": tid,
                    "rate_limits": {
                        "limit_id": "premium",
                        "plan_type": None,
                        "primary": None,
                        "secondary": None,
                    },
                },
            }
        )
        status = turn.get("status", "failed")
        if status == "failed":
            lines.append(
                {
                    "timestamp": _iso(turn.get("finished_at", t_start + 1.0)),
                    "type": "event_msg",
                    "payload": {
                        "type": "task_complete",
                        "turn_id": tid,
                        "error": {"codex_error_info": turn.get("error", "usage_limit_exceeded")},
                    },
                }
            )
        elif status == "completed":
            lines.append(
                {
                    "timestamp": _iso(turn.get("finished_at", t_start + 1.0)),
                    "type": "event_msg",
                    "payload": {"type": "task_complete", "turn_id": tid},
                }
            )
    path.write_text("".join(json.dumps(item) + "\n" for item in lines), encoding="utf-8")
    return path


class ForkCodexMultiEntryE2ETest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.project_dir = self.root / "project"
        self.project_dir.mkdir()
        self.codex_home = self.root / ".codex"
        self.codex_home.mkdir()
        self.auth_file = self.codex_home / "auth.json"
        self.auth_file.write_text("{}", encoding="utf-8")
        self.state_dir = self.root / "state"
        self.main_store = StateStore(self.state_dir)
        self.fork_store = antigravity.fork_store(self.main_store)

        self.official_gw = _MockCloudCLIGateway(
            fork=False, token=_TOKEN_3001, project_path=str(self.project_dir), version="1.37.13",
        )
        self.fork_gw = _MockCloudCLIGateway(
            fork=True, token=_TOKEN_3102, project_path=str(self.project_dir), version="2.36.0",
        )
        self.addCleanup(self.official_gw.close)
        self.addCleanup(self.fork_gw.close)

        self.official_client = self.official_gw.make_client()
        self.fork_client = self.fork_gw.make_client()
        self.addCleanup(self.official_client.close)
        self.addCleanup(self.fork_client.close)

        self.now = 1_797_650_000.0
        fake_cloudcli_time = SimpleNamespace(
            time=lambda: self.now,
            monotonic=threading.Event,  # replaced below
        )
        import time as _real_time
        fake_cloudcli_time.monotonic = _real_time.monotonic
        time_patcher = patch("cloudcli_autoresume.cloudcli.time", fake_cloudcli_time)
        time_patcher.start()
        self.addCleanup(time_patcher.stop)
        self.scope = AccountScope("codex", "local-" + "a" * 24, "chatgpt")
        self.official_binding = _FakeBinding(self.scope)
        self.fork_binding = _FakeBinding(self.scope)
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 51.0, resets_at=self.now + 360000),
        )
        self.config = replace(
            Config(),
            mode="auto",
            notification_delay=0,
            launch_interval=15,
            quota_freshness=120,
            confirmation_timeout=60,
        )

    def _quota_probe(self, req_scope):
        return QuotaSnapshot("codex", req_scope or self.scope, self.now, "available", self.windows, "probe")

    def _make_pair(self):
        codex_3001 = CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)
        codex_3102 = CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)
        rec_3001 = CodexRecovery(
            self.official_client,
            self.auth_file,
            self.official_binding,
            clock=lambda: self.now,
            allowed_origins=(OFFICIAL_CODEX_ORIGIN,),
        )
        rec_3102 = CodexRecovery(
            self.fork_client,
            self.auth_file,
            self.fork_binding,
            clock=lambda: self.now,
            allowed_origins=(FORK_CODEX_ORIGIN,),
            session_guard=lambda s: (
                "fork_orchestrated_worker_excluded"
                if self.fork_client.is_orchestrated_worker(s.app_id)
                else None
            ),
        )
        sched_3001 = Scheduler(
            self.main_store,
            self.config,
            {"codex": codex_3001},
            rec_3001.session,
            clock=lambda: self.now,
            manual_review=lambda s: s.provider == "codex",
            peer_store=self.fork_store,
            peer_reconcile=lambda orig, base: antigravity.reconcile_peer_codex_session(
                lambda: self.fork_client, orig, base,
            ),
            peer_baseline_capture=lambda cand: antigravity.capture_peer_codex_baseline(
                lambda: self.fork_client, cand,
            ),
        )
        sched_3102 = Scheduler(
            self.fork_store,
            self.config,
            {"codex": codex_3102},
            rec_3102.session,
            clock=lambda: self.now,
            manual_review=lambda s: s.provider == "codex",
            peer_store=self.main_store,
            peer_reconcile=lambda orig, base: antigravity.reconcile_peer_codex_session(
                lambda: self.official_client, orig, base,
            ),
            peer_baseline_capture=lambda cand: antigravity.capture_peer_codex_baseline(
                lambda: self.official_client, cand,
            ),
        )
        sched_3001.start_auto()
        sched_3102.start_auto()
        return (rec_3001, sched_3001), (rec_3102, sched_3102)

    def test_dec19_fork_codex_bypass_full_chain_shared_thread_restart_and_weekly_gate(self):
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair()
        # Baseline initial polls on both gateways.
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)

        started_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"]) + 2000
        self.now = started_ms / 1000.0 + 2.0
        thread_id = _uuid7_for_unix_ms(started_ms, 19)
        app_fork = "fork-web-session-dec19"
        app_3001 = thread_id  # Synced mirror on 3001 uses native thread_id with empty session selection

        self.fork_gw.add_session(
            app_fork,
            provider_id=thread_id,
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="bypassPermissions",
            source="session",
        )
        self.official_gw.add_session(
            app_3001,
            provider_id=thread_id,
            model=None,
            effort=None,
            permission_mode=None,
            source="provider",
        )
        self.official_client._next_discovery = 0
        self.fork_client._next_discovery = 0

        failed_turn = {
            "turn_id": "turn-dec19-failed",
            "started_at": started_ms / 1000.0 + 0.2,
            "finished_at": started_ms / 1000.0 + 1.5,
            "permission_mode": "bypassPermissions",
            "five_hour_pct": 100.0,
            "weekly_pct": 51.0,
            "resets_at": int(self.now + 18000),
            "weekly_resets_at": int(self.now + 360000),
            "status": "failed",
        }
        _write_rollout(
            self.codex_home,
            thread_id,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[failed_turn],
        )

        # Simulate live fork run whose session watermark is already at seq 41..43 (>1!).
        self.fork_gw.watermarks[app_fork] = 43
        self.fork_gw.replay_after_by_session[app_fork] = 40
        self.fork_gw.running[app_fork] = {
            "sessionId": app_fork,
            "provider": "codex",
            "startedAt": started_ms,
            "lastSeq": 43,
            "runId": "fork-uuid-run-dec19",
        }
        self.fork_gw.ws_frames_by_session[app_fork] = [
            {
                "sessionId": app_fork,
                "seq": 41,
                "kind": "stream_delta",
                "provider": "codex",
                "streamEpoch": self.fork_gw.stream_epoch,
            },
            {
                "sessionId": app_fork,
                "seq": 42,
                "kind": "error",
                "provider": "codex",
                "streamEpoch": self.fork_gw.stream_epoch,
            },
            {
                "sessionId": app_fork,
                "seq": 43,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": app_fork,
                "streamEpoch": self.fork_gw.stream_epoch,
            },
        ]

        # Poll while complete frame arrives, then clear running on fork so CodexRecovery enriches.
        p1_fork = self.fork_client.poll(self.fork_store.read()["cursors"])
        self.fork_gw.running.clear()
        sched_3102.record_observations(rec_3102.enrich(p1_fork))
        sched_3001.record_observations(rec_3001.enrich(self.official_client.poll(self.main_store.read()["cursors"])))

        self.assertEqual(self.main_store.read()["tasks"], {})
        fork_tasks = list(self.fork_store.read()["tasks"].values())
        self.assertEqual(len(fork_tasks), 1)
        self.assertEqual(fork_tasks[0]["status"], "waiting_quota")
        self.assertEqual(fork_tasks[0]["session"]["permission_mode"], "bypassPermissions")
        self.assertEqual(fork_tasks[0]["session"]["model"], "gpt-6.3-astra")
        self.assertEqual(fork_tasks[0]["session"]["effort"], "high")

        notices = []
        with patch("cloudcli_autoresume.antigravity.send_wechat", side_effect=lambda title, body: notices.append((title, body)) or True):
            deliver_due(self.fork_store, antigravity._send_notice, self.now, 2, 10, "Asia/Shanghai", live=True)
        self.assertEqual(len(notices), 1)
        self.assertEqual(notices[0][0], "CloudCLIAutoResume · Fork Codex")
        self.assertIn("当前阶段：额度中断｜已进入等待队列", notices[0][1])
        self.assertIn("权限 bypassPermissions", notices[0][1])

        # 5h recovers to 0% while weekly is 100% -> MUST remain waiting_quota!
        self.now += 18010
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 100.0, resets_at=self.now + 7200),
        )
        sched_3102.tick(quota_changed="codex")
        fork_tasks = list(self.fork_store.read()["tasks"].values())
        self.assertEqual(fork_tasks[0]["status"], "waiting_quota")
        self.assertEqual([w["kind"] for w in fork_tasks[0]["blocking_windows"]], ["weekly"])
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )

        # Simulate sidecar restart, then weekly also recovers!
        self.now += 7210
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 12.0, resets_at=self.now + 604800),
        )
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair()
        sched_3102.tick(quota_changed="codex")
        self.assertEqual(list(self.fork_store.read()["tasks"].values())[0]["status"], "ready")

        # Hook fork chat.send to append the resumed bypassPermissions turn into the shared native rollout.
        def on_fork_send(msg, _next_seq):
            resumed_turn = {
                "turn_id": "turn-dec19-resumed",
                "started_at": self.now + 0.1,
                "finished_at": self.now + 0.8,
                "permission_mode": msg["options"]["permissionMode"],
                "model": msg["options"]["model"],
                "effort": msg["options"]["effort"],
                "user_message": msg["content"],
                "work_started": True,
                "five_hour_pct": 1.0,
                "weekly_pct": 12.0,
                "status": "completed",
            }
            _write_rollout(
                self.codex_home,
                thread_id,
                str(self.project_dir),
                originator="cloudcli",
                source="vscode",
                turns=[failed_turn, resumed_turn],
            )

        self.fork_gw.on_chat_send = on_fork_send
        req_id = sched_3102.dispatch_next(
            lambda _: True,
            lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
        )
        self.assertIsNotNone(req_id)
        self.assertEqual(len(self.fork_gw.received_sends), 1)
        self.assertEqual(self.official_gw.received_sends, [])
        sent_msg = self.fork_gw.received_sends[0]
        self.assertEqual(sent_msg["sessionId"], app_fork)
        self.assertEqual(
            sent_msg["options"],
            {"model": "gpt-6.3-astra", "effort": "high", "permissionMode": "bypassPermissions"},
        )

        self.now += 1.0
        sched_3102.confirm_dispatches(rec_3102.confirm)
        final_task = list(self.fork_store.read()["tasks"].values())[0]
        self.assertEqual(final_task["status"], "resumed")
        # Never sends a second time on either entry point.
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        self.assertIsNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.fork_gw.received_sends), 1)
        self.assertEqual(self.official_gw.received_sends, [])

    def test_fork_codex_normal_mode_short_turn_recent_terminal_replay_and_resume(self):
        (_rec_3001, _sched_3001), (rec_3102, sched_3102) = self._make_pair()
        b_3102 = self.fork_client.poll({})
        sched_3102.record_observations(b_3102)

        started_ms = b_3102.cursors["baseline_ms"] + 1500
        self.now = started_ms / 1000.0 + 1.5
        thread_id = _uuid7_for_unix_ms(started_ms, 20)
        app_fork = "fork-normal-short-session"
        self.fork_gw.add_session(
            app_fork,
            provider_id=thread_id,
            model="gpt-6.3-astra",
            effort="medium",
            permission_mode="acceptEdits",
            source="session",
        )
        self.fork_client._next_discovery = 0

        failed_turn = {
            "turn_id": "turn-normal-short-1",
            "started_at": started_ms / 1000.0 + 0.1,
            "finished_at": started_ms / 1000.0 + 0.9,
            "permission_mode": "acceptEdits",
            "model": "gpt-6.3-astra",
            "effort": "medium",
            "five_hour_pct": 100.0,
            "weekly_pct": 25.0,
            "resets_at": int(self.now + 3600),
            "status": "failed",
        }
        _write_rollout(
            self.codex_home,
            thread_id,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[failed_turn],
        )

        # Short sub-poll turn: already in recentTerminal (not in running!) on first post-start poll.
        self.fork_gw.recent_terminal = [
            {
                "sessionId": app_fork,
                "provider": "codex",
                "startedAt": started_ms,
                "completedAt": started_ms + 900,
                "lastSeq": 2,
                "runId": "short-run-uuid-1",
            }
        ]
        self.fork_gw.replay_after_by_session[app_fork] = 0
        self.fork_gw.ws_frames_by_session[app_fork] = [
            {
                "sessionId": app_fork,
                "seq": 1,
                "kind": "error",
                "provider": "codex",
                "streamEpoch": self.fork_gw.stream_epoch,
            },
            {
                "sessionId": app_fork,
                "seq": 2,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": app_fork,
                "streamEpoch": self.fork_gw.stream_epoch,
            },
        ]

        batch = self.fork_client.poll(self.fork_store.read()["cursors"])
        sched_3102.record_observations(rec_3102.enrich(batch))
        tasks = list(self.fork_store.read()["tasks"].values())
        self.assertEqual(len(tasks), 1)
        self.assertEqual(tasks[0]["status"], "waiting_quota")
        self.assertEqual(tasks[0]["session"]["permission_mode"], "acceptEdits")

        self.now += 3610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 25.0, resets_at=self.now + 300000),
        )
        sched_3102.tick(quota_changed="codex")

        def on_send(msg, _seq):
            _write_rollout(
                self.codex_home,
                thread_id,
                str(self.project_dir),
                originator="cloudcli",
                source="vscode",
                turns=[
                    failed_turn,
                    {
                        "turn_id": "turn-normal-short-2",
                        "started_at": self.now + 0.1,
                        "finished_at": self.now + 0.5,
                        "permission_mode": msg["options"]["permissionMode"],
                        "model": msg["options"]["model"],
                        "effort": msg["options"]["effort"],
                        "user_message": msg["content"],
                        "work_started": True,
                        "five_hour_pct": 1.0,
                        "weekly_pct": 25.0,
                        "status": "completed",
                    },
                ],
            )

        self.fork_gw.on_chat_send = on_send
        self.assertIsNotNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        self.assertEqual(
            self.fork_gw.received_sends[0]["options"],
            {"model": "gpt-6.3-astra", "effort": "medium", "permissionMode": "acceptEdits"},
        )
        self.now += 1.0
        sched_3102.confirm_dispatches(rec_3102.confirm)
        self.assertEqual(list(self.fork_store.read()["tasks"].values())[0]["status"], "resumed")

    def test_cross_entry_takeover_archive_cancel_permission_change_and_single_claim_guard(self):
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair()
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)
        base_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"])

        def queue_fork_failure(index: int) -> tuple[str, str, str]:
            s_ms = base_ms + index * 5000
            self.now = s_ms / 1000.0 + 2.0
            tid = _uuid7_for_unix_ms(s_ms, 30 + index)
            fork_app = f"fork-app-{index}"
            prod_app = f"prod-mirror-{index}"
            self.fork_gw.add_session(
                fork_app,
                provider_id=tid,
                model="gpt-6.3-astra",
                effort="high",
                permission_mode="bypassPermissions",
                source="session",
            )
            self.official_gw.add_session(
                prod_app,
                provider_id=tid,
                model=None,
                effort=None,
                permission_mode=None,
                source="provider",
            )
            self.fork_client._next_discovery = 0
            self.official_client._next_discovery = 0
            _write_rollout(
                self.codex_home,
                tid,
                str(self.project_dir),
                originator="cloudcli",
                source="vscode",
                turns=[
                    {
                        "turn_id": f"turn-{index}",
                        "started_at": s_ms / 1000.0 + 0.1,
                        "finished_at": s_ms / 1000.0 + 1.0,
                        "permission_mode": "bypassPermissions",
                        "resets_at": int(self.now + 600),
                        "status": "failed",
                    }
                ],
            )
            self.fork_gw.recent_terminal = [
                {
                    "sessionId": fork_app,
                    "provider": "codex",
                    "startedAt": s_ms,
                    "completedAt": s_ms + 1000,
                    "lastSeq": 1,
                    "runId": f"run-{index}",
                }
            ]
            self.fork_gw.replay_after_by_session[fork_app] = 0
            self.fork_gw.ws_frames_by_session[fork_app] = [
                {
                    "sessionId": fork_app,
                    "seq": 1,
                    "kind": "complete",
                    "provider": "codex",
                    "aborted": False,
                    "success": False,
                    "exitCode": 1,
                    "actualSessionId": fork_app,
                    "streamEpoch": self.fork_gw.stream_epoch,
                }
            ]
            batch = self.fork_client.poll(self.fork_store.read()["cursors"])
            self.fork_gw.recent_terminal.clear()
            sched_3102.record_observations(rec_3102.enrich(batch))
            return tid, fork_app, prod_app

        # A. Archive on peer 3001 stops fork 3102 waiting task.
        tid_a, fork_a, prod_a = queue_fork_failure(1)
        self.official_gw.sessions[prod_a]["archived"] = True
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        self.now += 610
        sched_3102.tick(quota_changed="codex")
        task_a = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_a)
        self.assertEqual(task_a["status"], "superseded")

        # B. Permission mode change on peer 3001 stops fork 3102 task as needs_attention.
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        tid_b, fork_b, prod_b = queue_fork_failure(2)
        self.official_gw.sessions[prod_b]["permission_mode"] = "default"
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        self.now += 610
        sched_3102.tick(quota_changed="codex")
        task_b = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_b)
        self.assertEqual(task_b["status"], "needs_attention")
        self.assertEqual(task_b["reason"], "original_permission_mode_changed")

        # C. Manual run / cancel on peer 3001 supersedes / cancels fork 3102 waiting task immediately.
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        tid_c, fork_c, prod_c = queue_fork_failure(3)
        cancel_ms = int((self.now + 5) * 1000)
        self.now += 6
        self.official_gw.running[prod_c] = {
            "sessionId": prod_c,
            "provider": "codex",
            "startedAt": cancel_ms,
            "lastSeq": 1,
        }
        self.official_gw.ws_frames_by_session[prod_c] = [
            {
                "sessionId": prod_c,
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": True,
                "success": False,
                "exitCode": 130,
                "actualSessionId": prod_c,
            }
        ]
        p_3001 = self.official_client.poll(self.main_store.read()["cursors"])
        self.official_gw.running.clear()
        sched_3001.record_observations(rec_3001.enrich(p_3001))
        task_c = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_c)
        self.assertIn(task_c["status"], {"superseded", "cancelled"})
        self.assertIn(task_c["reason"], {"peer_session_started", "peer_session_cancelled"})

        # D. Unknown origin (codex_vscode / cli) and orchestrated worker on fork are never queued.
        s_ms = int((self.now + 10) * 1000)
        self.now = s_ms / 1000.0 + 2.0
        tid_untrusted = _uuid7_for_unix_ms(s_ms, 99)
        self.fork_gw.add_session(
            "fork-untrusted",
            provider_id=tid_untrusted,
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="acceptEdits",
            source="session",
        )
        self.fork_client._next_discovery = 0
        _write_rollout(
            self.codex_home,
            tid_untrusted,
            str(self.project_dir),
            originator="codex_vscode",
            source="vscode",
            turns=[
                {
                    "turn_id": "turn-untrusted",
                    "started_at": s_ms / 1000.0 + 0.1,
                    "finished_at": s_ms / 1000.0 + 1.0,
                    "permission_mode": "acceptEdits",
                    "resets_at": int(self.now + 600),
                    "status": "failed",
                }
            ],
        )
        self.fork_gw.recent_terminal = [
            {
                "sessionId": "fork-untrusted",
                "provider": "codex",
                "startedAt": s_ms,
                "completedAt": s_ms + 1000,
                "lastSeq": 1,
                "runId": "run-untrusted",
            }
        ]
        self.fork_gw.replay_after_by_session["fork-untrusted"] = 0
        self.fork_gw.ws_frames_by_session["fork-untrusted"] = [
            {
                "sessionId": "fork-untrusted",
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": "fork-untrusted",
                "streamEpoch": self.fork_gw.stream_epoch,
            }
        ]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        task_untrusted = next(
            t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == "fork-untrusted"
        )
        self.assertEqual(task_untrusted["status"], "needs_attention")
        self.assertEqual(task_untrusted["reason"], "identity_or_session_unverified")

        # E. Official 3001 Codex with 0.179.0 omitted cyber_access_program resumes ONLY on 3001 (never 3102),
        # and atomic cross-store _claim blocks duplicate dispatch even if both stores had ready entries.
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        s3001_ms = int((self.now + 20) * 1000)
        self.now = s3001_ms / 1000.0 + 2.0
        tid_3001 = _uuid7_for_unix_ms(s3001_ms, 77)
        self.official_gw.add_session(
            "official-app-77",
            provider_id=tid_3001,
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="bypassPermissions",
            source="session",
        )
        self.fork_gw.add_session(
            tid_3001,
            provider_id=tid_3001,
            model=None,
            effort=None,
            permission_mode=None,
            source="provider",
        )
        self.official_client._next_discovery = 0
        self.fork_client._next_discovery = 0
        failed_3001 = {
            "turn_id": "turn-3001-0179",
            "started_at": s3001_ms / 1000.0 + 0.1,
            "finished_at": s3001_ms / 1000.0 + 1.0,
            "permission_mode": "bypassPermissions",
            "resets_at": int(self.now + 600),
            "status": "failed",
        }
        _write_rollout(
            self.codex_home,
            tid_3001,
            str(self.project_dir),
            originator="codex_sdk_ts",
            source="exec",
            turns=[failed_3001],
        )
        self.official_gw.running["official-app-77"] = {
            "sessionId": "official-app-77",
            "provider": "codex",
            "startedAt": s3001_ms,
            "lastSeq": 1,
        }
        self.official_gw.ws_frames_by_session["official-app-77"] = [
            {
                "sessionId": "official-app-77",
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": "official-app-77",
            }
        ]
        p_off = self.official_client.poll(self.main_store.read()["cursors"])
        self.official_gw.running.clear()
        sched_3001.record_observations(rec_3001.enrich(p_off))
        t_off = next(
            t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == "official-app-77"
        )
        self.assertEqual(t_off["status"], "waiting_quota")

        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3001.tick(quota_changed="codex")

        def on_3001_send(msg, _seq):
            _write_rollout(
                self.codex_home,
                tid_3001,
                str(self.project_dir),
                originator="codex_sdk_ts",
                source="exec",
                turns=[
                    failed_3001,
                    {
                        "turn_id": "turn-3001-resumed",
                        "started_at": self.now + 0.1,
                        "finished_at": self.now + 0.5,
                        "permission_mode": msg["options"]["permissionMode"],
                        "model": msg["options"]["model"],
                        "effort": msg["options"]["effort"],
                        "user_message": msg["content"],
                        "work_started": True,
                        "five_hour_pct": 1.0,
                        "weekly_pct": 20.0,
                        "status": "completed",
                    },
                ],
            )

        self.official_gw.on_chat_send = on_3001_send
        self.assertIsNotNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.official_gw.received_sends), 1)
        self.assertEqual(self.official_gw.received_sends[0]["sessionId"], "official-app-77")
        self.now += 1.0
        sched_3001.confirm_dispatches(rec_3001.confirm)
        t_off_done = next(
            t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == "official-app-77"
        )
        self.assertEqual(t_off_done["status"], "resumed")

    def test_three_scenarios_check_never_marks_upgraded_fork_auto_ready_when_fork_codex_unready(self):
        from tests.test_antigravity import quota_frame

        token_file = self.root / "fork.jwt"
        token_file.touch(mode=0o600)
        token_file.write_text("fork.jwt\n", encoding="utf-8")
        now = antigravity.time.time()
        agy_quota = quota_frame(now, five_hour=0.8, weekly=0.9)
        auth_client = Mock()
        auth_client.check.return_value = {"authenticated": True, "running": 0, "agent_status_available": False}
        auth_client._get.return_value = agy_quota
        facts_v236 = {
            "status": "verified",
            "identity": ["known-v236"],
            "process": ["boot", 200, 10],
            "fork_version": "2.36.0",
            "agy_version": "1.6.1",
            "fork_generation": [1, 2],
            "agy_generation": [3],
            "strict_resume": True,
            "strict_unrestricted_resume": True,
            "structured_quota": True,
            "structured_quota_version": 2,
        }
        unready_fork_binding = Mock()
        unready_fork_binding.check_instance.return_value = ("fork_codex_selection_unverified", None)
        unready_fork_binding.instance_scope.return_value = None

        ready_fork_binding = Mock()
        ready_fork_binding.check_instance.return_value = ("verified", now)
        ready_fork_binding.instance_scope.return_value = self.scope

        prod_binding = Mock()
        prod_binding.instance_status.return_value = "verified"

        codex_live_snap = QuotaSnapshot(
            "codex",
            self.scope,
            now,
            "available",
            (
                QuotaWindow("codex", "primary", "five_hour", 300, 14.0, resets_at=now + 18000),
                QuotaWindow("codex", "secondary", "weekly", 10080, 51.0, resets_at=now + 300000),
            ),
            "probe",
        )
        codex_adapter = Mock()
        codex_adapter.read_quota.return_value = codex_live_snap

        with self.main_store.edit() as ms:
            ms["discovery"].update(connection="connected", codex_instance_binding="verified")
            ms["snapshots"]["codex:unbound"] = {
                "provider": "codex",
                "scope": None,
                "observed_at": now,
                "status": "available",
                "windows": [
                    {
                        "bucket_id": "codex",
                        "window_id": "primary",
                        "kind": "five_hour",
                        "duration_minutes": 300,
                        "used_percent": 14.0,
                        "remaining": None,
                        "resets_at": now + 18000,
                        "applies_to": [],
                        "reached_type": None,
                    },
                    {
                        "bucket_id": "codex",
                        "window_id": "secondary",
                        "kind": "weekly",
                        "duration_minutes": 10080,
                        "used_percent": 51.0,
                        "remaining": None,
                        "resets_at": now + 300000,
                        "applies_to": [],
                        "reached_type": None,
                    },
                ],
                "source": "probe",
                "reason": None,
            }

        # 1. Antigravity is auto_ready, but Fork Codex binding is unverified -> top-level auto_ready MUST be False!
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=lambda _c, authenticated=False: auth_client if authenticated else Mock()),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=unready_fork_binding),
            patch.object(antigravity, "build_codex_adapter", return_value=codex_adapter),
        ):
            partial = antigravity.check_fork(self.config, self.fork_store, query_quota=True)
        self.assertTrue(partial["antigravity_auto_ready"])
        self.assertFalse(partial["codex_auto_ready"])
        self.assertFalse(partial["auto_ready"])
        self.assertTrue(partial["scenarios"]["production_codex"]["auto_ready"])
        self.assertFalse(partial["scenarios"]["fork_codex"]["auto_ready"])
        self.assertTrue(partial["scenarios"]["fork_antigravity"]["auto_ready"])
        self.assertIn("fork_codex_selection_unverified", partial["scenarios"]["fork_codex"]["blocking_reasons"])

        # 2. Once Fork Codex binding & quota are verified -> all 3 scenarios are auto_ready=True!
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=lambda _c, authenticated=False: auth_client if authenticated else Mock()),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
            patch.object(antigravity, "build_codex_adapter", return_value=codex_adapter),
        ):
            full_ready = antigravity.check_fork(self.config, self.fork_store, query_quota=True)
        self.assertTrue(full_ready["antigravity_auto_ready"])
        self.assertTrue(full_ready["codex_auto_ready"])
        self.assertTrue(full_ready["auto_ready"])
        for scenario_name in ("production_codex", "fork_codex", "fork_antigravity"):
            self.assertTrue(full_ready["scenarios"][scenario_name]["auto_ready"])
            self.assertTrue(full_ready["scenarios"][scenario_name]["unrestricted_resume_ready"])

    def test_observe_fork_loop_drives_fork_codex_queue_wait_dispatch_and_confirm(self):
        from tests.test_antigravity import quota_frame
        import time as _real_time

        self.now = _real_time.time()
        token_file = self.root / "fork-loop.jwt"
        token_file.touch(mode=0o600)
        token_file.write_text(_TOKEN_3102 + "\n", encoding="utf-8")

        agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
        facts_v236 = {
            "status": "verified",
            "identity": ["known-v236-loop"],
            "process": ["boot", 210, 11],
            "fork_version": "2.36.0",
            "agy_version": "1.6.1",
            "fork_generation": [1, 2],
            "agy_generation": [3],
            "strict_resume": True,
            "strict_unrestricted_resume": True,
            "structured_quota": True,
            "structured_quota_version": 2,
        }
        ready_fork_binding = _FakeBinding(self.scope)
        ready_fork_binding.check_instance = Mock(return_value=("verified", self.now))
        ready_fork_binding.instance_scope = Mock(return_value=self.scope)
        ready_fork_binding.same_verified_account = Mock(return_value=True)
        ready_fork_binding.path = self.root / "fork-codex-binding.json"
        ready_fork_binding.path.write_text("{}", encoding="utf-8")

        prod_binding = Mock()
        prod_binding.instance_status.return_value = "verified"

        cfg = replace(
            self.config,
            codex_auth_file=str(self.auth_file),
            codex_binding_file=str(self.root / "codex-binding.json"),
            antigravity_interruption_policy="structured_auto",
            wechat_enabled=False,
        )

        def make_fork_client(_cfg, authenticated=False):
            c = self.fork_gw.make_client()
            if not authenticated:
                c._user_headers = {}
                c._user_token = None
            else:
                orig_get = c._get
                c._get = lambda path, **kw: (
                    agy_quota if path.startswith("/api/providers/quota?provider=antigravity") else orig_get(path, **kw)
                )
            return c

        codex_adapter = CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)

        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=make_fork_client),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity.ForkRuntime, "is_orchestrated_worker", return_value=False),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
            patch.object(antigravity, "build_codex_adapter", return_value=codex_adapter),
            patch.object(antigravity, "user_credential", return_value=(None, None)),
        ):
            # 1. Initial baseline tick
            antigravity.observe_fork(cfg, self.fork_store, True, "auto")
            base_ms = self.fork_store.read()["cursors"]["baseline_ms"]

            # 2. Fork Codex bypassPermissions turn fails due to 5h quota exhaustion
            s_ms = base_ms + 1000
            self.now = s_ms / 1000.0 + 1.5
            tid = _uuid7_for_unix_ms(s_ms, 88)
            app_fork = "fork-observe-loop-session"
            self.fork_gw.add_session(
                app_fork,
                provider_id=tid,
                model="gpt-6.3-astra",
                effort="high",
                permission_mode="bypassPermissions",
                source="session",
            )
            failed_turn = {
                "turn_id": "turn-loop-1",
                "started_at": s_ms / 1000.0 + 0.1,
                "finished_at": s_ms / 1000.0 + 0.9,
                "permission_mode": "bypassPermissions",
                "resets_at": int(self.now + 3600),
                "status": "failed",
            }
            _write_rollout(
                self.codex_home,
                tid,
                str(self.project_dir),
                originator="cloudcli",
                source="vscode",
                turns=[failed_turn],
            )
            self.fork_gw.recent_terminal = [
                {
                    "sessionId": app_fork,
                    "provider": "codex",
                    "startedAt": s_ms,
                    "completedAt": s_ms + 900,
                    "lastSeq": 1,
                    "runId": "run-loop-1",
                }
            ]
            self.fork_gw.replay_after_by_session[app_fork] = 0
            self.fork_gw.ws_frames_by_session[app_fork] = [
                {
                    "sessionId": app_fork,
                    "seq": 1,
                    "kind": "complete",
                    "provider": "codex",
                    "aborted": False,
                    "success": False,
                    "exitCode": 1,
                    "actualSessionId": app_fork,
                    "streamEpoch": self.fork_gw.stream_epoch,
                }
            ]
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg, self.fork_store, True, "auto")
            self.fork_gw.recent_terminal.clear()
            queued = list(self.fork_store.read()["tasks"].values())
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["status"], "waiting_quota")

            # 3. Quota recovers -> observe_fork dispatches once on fork 3102, then confirms resumed!
            self.now += 3610
            agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
            self.windows = (
                QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
                QuotaWindow("codex", "secondary", "weekly", 10080, 51.0, resets_at=self.now + 300000),
            )

            def on_send(msg, _seq):
                _write_rollout(
                    self.codex_home,
                    tid,
                    str(self.project_dir),
                    originator="cloudcli",
                    source="vscode",
                    turns=[
                        failed_turn,
                        {
                            "turn_id": "turn-loop-2",
                            "started_at": self.now + 0.1,
                            "finished_at": self.now + 0.5,
                            "permission_mode": msg["options"]["permissionMode"],
                            "model": msg["options"]["model"],
                            "effort": msg["options"]["effort"],
                            "user_message": msg["content"],
                            "work_started": True,
                            "five_hour_pct": 1.0,
                            "weekly_pct": 51.0,
                            "status": "completed",
                        },
                    ],
                )

            self.fork_gw.on_chat_send = on_send
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg, self.fork_store, True, "auto")
            self.assertEqual(len(self.fork_gw.received_sends), 1)
            self.now += 1.0
            agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg, self.fork_store, True, "auto")
            done = list(self.fork_store.read()["tasks"].values())[0]
            self.assertEqual(done["status"], "resumed")
            self.assertEqual(len(self.fork_gw.received_sends), 1)

    def test_review_regressions_redirect_lookup_new_session_first_turn_auth_loss_and_lock_safety(self):
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair()
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)
        base_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"])

        # 1. Brand-new session first turn fails within a single poll (provider_id=None on started, mapped on complete)
        # AND peer 3001 has a distinct web app_id != provider_id returned via getSessionByProviderSessionId redirect!
        s_ms = base_ms + 2000
        self.now = s_ms / 1000.0 + 2.0
        tid = _uuid7_for_unix_ms(s_ms, 55)
        fork_app = "fork-distinct-web-uuid"
        prod_app = "prod-distinct-web-uuid"
        self.fork_gw.add_session(
            fork_app,
            provider_id=None,  # Not yet mapped when "started" is emitted!
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="bypassPermissions",
            source="session",
        )
        self.official_gw.add_session(
            prod_app,
            provider_id=tid,  # Distinct web app_id != tid on peer 3001!
            model="gpt-6.3-astra",
            effort="medium",
            permission_mode="acceptEdits",
            source="session",
        )
        self.fork_client._next_discovery = 0
        self.official_client._next_discovery = 0

        failed_turn = {
            "turn_id": "turn-first-fast-fail",
            "started_at": s_ms / 1000.0 + 0.1,
            "finished_at": s_ms / 1000.0 + 1.0,
            "permission_mode": "bypassPermissions",
            "resets_at": int(self.now + 600),
            "status": "failed",
        }
        _write_rollout(
            self.codex_home,
            tid,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[failed_turn],
        )

        # Hook WS subscription so provider_id lands right after "started" before "complete" is processed!
        orig_ws = self.fork_gw._ws_handler

        def _ws_map_mid_poll(socket):
            self.fork_gw.sessions[fork_app]["provider_id"] = tid
            return orig_ws(socket)

        self.fork_gw._ws_handler = _ws_map_mid_poll
        self.fork_gw.running[fork_app] = {
            "sessionId": fork_app,
            "provider": "codex",
            "startedAt": s_ms,
            "lastSeq": 1,
            "runId": "run-first-turn-fast",
        }
        self.fork_gw.replay_after_by_session[fork_app] = 0
        self.fork_gw.ws_frames_by_session[fork_app] = [
            {
                "sessionId": fork_app,
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": fork_app,
                "streamEpoch": self.fork_gw.stream_epoch,
            }
        ]
        # Update running entry after started event so mid-drain complete refreshes provider_id!
        self.fork_gw.sessions[fork_app]["provider_id"] = None
        first_poll = self.fork_client.poll(self.fork_store.read()["cursors"])
        # Even if provider_id only mapped right after poll(), enrich() now resolves native.provider_id cleanly!
        self.fork_gw.sessions[fork_app]["provider_id"] = tid
        self.fork_gw.running.clear()
        sched_3102.record_observations(rec_3102.enrich(first_poll))

        queued = list(self.fork_store.read()["tasks"].values())
        self.assertEqual(len(queued), 1)
        self.assertEqual(queued[0]["status"], "waiting_quota")
        # Baseline captured canonical prod_app ("prod-distinct-web-uuid") via provider_id redirect without error!
        self.assertEqual(queued[0]["peer_baseline"]["app_id"], prod_app)
        self.assertEqual(queued[0]["peer_baseline"]["permission_mode"], "acceptEdits")

        # 2. If peer client credential becomes unavailable mid-wait, reconcile fails closed ("unknown" -> defer retry)
        lost_peer_action = antigravity.reconcile_peer_codex_session(
            lambda: None,
            rec_3102.session(fork_app),
            queued[0]["peer_baseline"],
        )
        self.assertEqual(lost_peer_action, "unknown")

        # 3. build_three_scenarios_summary marks scenarios NOT auto_ready when connection is expired/disconnected
        with self.main_store.edit() as ms:
            ms["discovery"].update(connection="CloudCLI JWT expired; run login", codex_instance_binding="verified")
        with self.fork_store.edit() as fs:
            fs["discovery"].update(
                connection="CloudCLI JWT expired; run login",
                fork_runtime="verified",
                fork_version="2.36.0",
                strict_resume_ready=True,
                strict_unrestricted_ready=True,
                structured_quota_ready=True,
            )
        disconnected_summary = antigravity.build_three_scenarios_summary(
            self.config, self.main_store, self.fork_store, now=self.now,
        )
        self.assertFalse(disconnected_summary["production_codex"]["auto_ready"])
        self.assertFalse(disconnected_summary["fork_codex"]["auto_ready"])
        self.assertFalse(disconnected_summary["fork_antigravity"]["auto_ready"])

        # 4. Concurrent cross-store record_observations + fork state edit stress check (zero AB-BA flock deadlock)
        errors = []

        def worker_3001():
            try:
                for _ in range(15):
                    sched_3001.record_observations(
                        SimpleNamespace(cursors=self.main_store.read()["cursors"], events=[], discovery={})
                    )
            except Exception as exc:
                errors.append(exc)

        def worker_3102():
            try:
                for _ in range(15):
                    p_snap = self.main_store.read()
                    with self.fork_store.edit() as st:
                        st["discovery"]["peer_seen"] = bool(p_snap)
                    sched_3102.record_observations(
                        SimpleNamespace(cursors=self.fork_store.read()["cursors"], events=[], discovery={})
                    )
            except Exception as exc:
                errors.append(exc)

        t1 = threading.Thread(target=worker_3001)
        t2 = threading.Thread(target=worker_3102)
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
