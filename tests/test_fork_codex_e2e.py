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

    def _make_pair(
        self,
        *,
        peer_fork_client_factory=None,
        peer_official_client_factory=None,
        enable_peer_coordination: bool = True,
    ):
        codex_3001 = CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)
        codex_3102 = CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)
        rec_3001 = CodexRecovery(
            self.official_client,
            self.auth_file,
            self.official_binding,
            clock=lambda: self.now,
            allowed_origins=(OFFICIAL_CODEX_ORIGIN,),
            peer_origins_provider=lambda: (FORK_CODEX_ORIGIN,),
        )
        rec_3102 = CodexRecovery(
            self.fork_client,
            self.auth_file,
            self.fork_binding,
            clock=lambda: self.now,
            allowed_origins=(FORK_CODEX_ORIGIN,),
            peer_origins_provider=lambda: (OFFICIAL_CODEX_ORIGIN,),
            session_guard=lambda s: (
                "fork_orchestrated_worker_excluded"
                if self.fork_client.is_orchestrated_worker(s.app_id)
                else None
            ),
        )
        fork_factory = (lambda: self.fork_client) if peer_fork_client_factory is None else peer_fork_client_factory
        official_factory = (
            (lambda: self.official_client)
            if peer_official_client_factory is None
            else peer_official_client_factory
        )
        sched_3001 = Scheduler(
            self.main_store,
            self.config,
            {"codex": codex_3001},
            rec_3001.session,
            clock=lambda: self.now,
            manual_review=lambda s: s.provider == "codex",
            peer_store=self.fork_store if enable_peer_coordination else None,
            peer_reconcile=(
                (
                    lambda orig, base, *, peer_has_history=False: antigravity.reconcile_peer_codex_session_with_baseline(
                        fork_factory,
                        orig,
                        base,
                        peer_has_history=peer_has_history,
                        created_on_peer=rec_3001.created_on_peer(orig),
                        origin_verified_self=rec_3001.created_on_self(orig),
                    )
                )
                if enable_peer_coordination
                else None
            ),
            peer_baseline_capture=(
                (lambda cand: antigravity.capture_peer_codex_baseline(fork_factory, cand))
                if enable_peer_coordination
                else None
            ),
        )
        sched_3102 = Scheduler(
            self.fork_store,
            self.config,
            {"codex": codex_3102},
            rec_3102.session,
            clock=lambda: self.now,
            manual_review=lambda s: s.provider == "codex",
            peer_store=self.main_store if enable_peer_coordination else None,
            peer_reconcile=(
                (
                    lambda orig, base, *, peer_has_history=False: antigravity.reconcile_peer_codex_session_with_baseline(
                        official_factory,
                        orig,
                        base,
                        peer_has_history=peer_has_history,
                        created_on_peer=rec_3102.created_on_peer(orig),
                        origin_verified_self=rec_3102.created_on_self(orig),
                    )
                )
                if enable_peer_coordination
                else None
            ),
            peer_baseline_capture=(
                (lambda cand: antigravity.capture_peer_codex_baseline(official_factory, cand))
                if enable_peer_coordination
                else None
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

        # A2. Counterexample 1 (during wait + across restart): Peer web session replaced by different app_id -> 0 sends!
        base_ms = int((self.now + 10) * 1000)
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        tid_a2, fork_a2, prod_a2 = queue_fork_failure(11)
        self.official_gw.sessions.pop(prod_a2)
        self.official_gw.add_session("changed-peer-app-id", provider_id=tid_a2, source="provider")
        self.official_client._next_discovery = 0
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair()
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        self.now += 610
        sched_3102.tick(quota_changed="codex")
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        task_a2 = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_a2)
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertIsNone(task_a2["dispatch"])
        self.assertEqual(task_a2["status"], "superseded")
        self.assertEqual(task_a2["reason"], "peer_session_replaced")

        # A3. Counterexample 1 (after tick -> ready, before dispatch_next / simulate): 0 sends, no dispatch!
        base_ms = int((self.now + 10) * 1000)
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        tid_a3, fork_a3, prod_a3 = queue_fork_failure(12)
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        self.now += 610
        sched_3102.tick(quota_changed="codex")
        self.assertEqual(
            next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_a3)["status"],
            "ready",
        )
        self.official_gw.sessions.pop(prod_a3)
        self.official_gw.add_session("changed-after-ready-app-id", provider_id=tid_a3, source="provider")
        # Intentionally do NOT reset _next_discovery to prove find_session_by_provider_id bypasses stale 45s cache!
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        task_a3 = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_a3)
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertIsNone(task_a3["dispatch"])
        self.assertEqual(task_a3["status"], "superseded")
        self.assertEqual(task_a3["reason"], "peer_session_replaced")
        base_ms = int((self.now + 10) * 1000)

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

        # 2. If peer client credential becomes unavailable mid-wait, reconcile fails closed ("peer_session_state_unverified" -> defer retry)
        lost_peer_action = antigravity.reconcile_peer_codex_session(
            lambda: None,
            rec_3102.session(fork_app),
            queued[0]["peer_baseline"],
        )
        self.assertEqual(lost_peer_action, "peer_session_state_unverified")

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

    def test_counterexample_peer_client_missing_before_queue_restart_archived_and_short_turn_normal(self):
        # Exact reproduction of both counterexamples in CloudCLIAutoResume-peer-check-20261221.md:
        # 1) Fork 3102 bypassPermissions with peer client returning None BEFORE queue + restart + 3001 mirror archived
        peer_online = {"enabled": False}
        peer_factory = lambda: self.official_client if peer_online["enabled"] else None
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_official_client_factory=peer_factory,
        )
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)
        base_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"])

        s1_ms = base_ms + 2000
        self.now = s1_ms / 1000.0 + 2.0
        tid_bypass = _uuid7_for_unix_ms(s1_ms, 101)
        app_fork_bp = "fork-ce1-bypass"
        app_3001_bp = tid_bypass
        self.fork_gw.add_session(
            app_fork_bp,
            provider_id=tid_bypass,
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="bypassPermissions",
            source="session",
        )
        self.official_gw.add_session(
            app_3001_bp,
            provider_id=tid_bypass,
            model=None,
            effort=None,
            permission_mode=None,
            source="provider",
        )
        self.fork_client._next_discovery = 0
        self.official_client._next_discovery = 0
        _write_rollout(
            self.codex_home,
            tid_bypass,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[
                {
                    "turn_id": "turn-ce1-failed",
                    "started_at": s1_ms / 1000.0 + 0.2,
                    "finished_at": s1_ms / 1000.0 + 1.5,
                    "permission_mode": "bypassPermissions",
                    "five_hour_pct": 100.0,
                    "weekly_pct": 51.0,
                    "resets_at": int(self.now + 18000),
                    "weekly_resets_at": int(self.now + 360000),
                    "status": "failed",
                }
            ],
        )
        self.fork_gw.running[app_fork_bp] = {
            "sessionId": app_fork_bp,
            "provider": "codex",
            "startedAt": s1_ms,
            "lastSeq": 1,
            "runId": "run-ce1",
        }
        self.fork_gw.replay_after_by_session[app_fork_bp] = 0
        self.fork_gw.ws_frames_by_session[app_fork_bp] = [
            {
                "sessionId": app_fork_bp,
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": app_fork_bp,
                "streamEpoch": self.fork_gw.stream_epoch,
            }
        ]
        p_ce1 = self.fork_client.poll(self.fork_store.read()["cursors"])
        self.fork_gw.running.clear()
        sched_3102.record_observations(rec_3102.enrich(p_ce1))

        ce1_task = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_bp)
        self.assertEqual(ce1_task["status"], "waiting_quota")
        # State 4 explicitly persisted: unverified baseline (never None / match!).
        self.assertEqual(ce1_task["peer_baseline"]["state"], antigravity.PEER_STATE_UNVERIFIED)
        self.assertTrue(ce1_task["peer_baseline"]["unverified"])

        # Simulate sidecar restart with same fault factory, archive mirror on 3001, and recover both windows!
        self.official_gw.sessions[app_3001_bp]["archived"] = True
        self.now += 25220
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 12.0, resets_at=self.now + 604800),
        )
        (_rec_3001, _sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_official_client_factory=peer_factory,
        )
        sched_3102.tick(quota_changed="codex")
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertEqual(self.official_gw.received_sends, [])
        ce1_after = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_bp)
        self.assertEqual(ce1_after["status"], "waiting_quota")
        self.assertEqual(ce1_after["reason"], "peer_session_state_unverified")
        self.assertIsNone(ce1_after["dispatch"])

        # Check 3-scenario summary does NOT report task as dispatchable while deferred on peer verification!
        with self.main_store.edit() as ms:
            ms["discovery"].update(connection="connected", codex_instance_binding="verified")
        with self.fork_store.edit() as fs:
            fs["discovery"].update(
                connection="connected",
                fork_runtime="verified",
                fork_version="2.36.0",
                fork_codex_instance_binding="verified",
                strict_resume_ready=True,
                strict_unrestricted_ready=True,
                structured_quota_ready=True,
            )
        scen = antigravity.build_three_scenarios_summary(
            replace(self.config, antigravity_enabled=True),
            self.main_store,
            self.fork_store,
            now=self.now,
        )
        self.assertEqual(scen["fork_codex"]["tasks"]["waiting"], 1)
        self.assertEqual(scen["fork_codex"]["tasks"]["dispatchable"], 0)
        self.assertIn("peer_session_state_unverified", scen["fork_codex"]["tasks"]["task_blocking_reasons"])

        # Once 3001 reconnects, archived mirror is discovered and task is immediately revoked (0 sends)!
        peer_online["enabled"] = True
        self.now += 120
        sched_3102.tick(quota_changed="codex")
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        self.assertEqual(self.fork_gw.received_sends, [])
        ce1_revoked = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_bp)
        self.assertEqual(ce1_revoked["status"], "superseded")
        self.assertEqual(ce1_revoked["reason"], "session_state_changed")

        # 2) Counterexample 2: Normal mode (acceptEdits) short-turn recentTerminal replay when peer client missing
        # from BEFORE queue time -> 0 sends, bounded backoff -> needs_attention after max_checks!
        peer_online["enabled"] = False
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 15.0, resets_at=self.now + 604800),
        )
        s2_ms = int((self.now + 10) * 1000)
        self.now = s2_ms / 1000.0 + 1.5
        tid_norm = _uuid7_for_unix_ms(s2_ms, 102)
        app_fork_norm = "fork-ce2-normal"
        self.fork_gw.add_session(
            app_fork_norm,
            provider_id=tid_norm,
            model="gpt-6.3-astra",
            effort="medium",
            permission_mode="acceptEdits",
            source="session",
        )
        self.fork_client._next_discovery = 0
        _write_rollout(
            self.codex_home,
            tid_norm,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[
                {
                    "turn_id": "turn-ce2-failed",
                    "started_at": s2_ms / 1000.0 + 0.1,
                    "finished_at": s2_ms / 1000.0 + 0.8,
                    "permission_mode": "acceptEdits",
                    "effort": "medium",
                    "five_hour_pct": 100.0,
                    "weekly_pct": 15.0,
                    "resets_at": int(self.now + 600),
                    "status": "failed",
                }
            ],
        )
        self.fork_gw.recent_terminal = [
            {
                "sessionId": app_fork_norm,
                "provider": "codex",
                "startedAt": s2_ms,
                "completedAt": s2_ms + 800,
                "lastSeq": 1,
                "runId": "run-ce2-short",
            }
        ]
        self.fork_gw.replay_after_by_session[app_fork_norm] = 0
        self.fork_gw.ws_frames_by_session[app_fork_norm] = [
            {
                "sessionId": app_fork_norm,
                "seq": 1,
                "kind": "complete",
                "provider": "codex",
                "aborted": False,
                "success": False,
                "exitCode": 1,
                "actualSessionId": app_fork_norm,
                "streamEpoch": self.fork_gw.stream_epoch,
            }
        ]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        self.fork_gw.recent_terminal.clear()

        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 15.0, resets_at=self.now + 604800),
        )
        for check_idx in range(self.config.max_checks):
            sched_3102.tick(quota_changed="codex")
            self.assertIsNone(
                sched_3102.dispatch_next(
                    lambda _: True,
                    lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
                )
            )
            t_cur = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_norm)
            if check_idx < self.config.max_checks - 1:
                self.assertEqual(t_cur["status"], "waiting_quota")
                self.assertEqual(t_cur["reason"], "peer_session_state_unverified")
                self.now = t_cur["next_check_at"] + 1
            else:
                self.assertEqual(t_cur["status"], "needs_attention")
                self.assertEqual(t_cur["failure_stage"], "resume_failed")
                self.assertEqual(t_cur["reason"], "peer_session_state_unverified")
        self.assertEqual(self.fork_gw.received_sends, [])

    def test_bidirectional_3001_and_3102_peer_reconnection_legacy_queue_single_entry_and_permissions(self):
        from cloudcli_autoresume.cloudcli import _RESUME_PERMISSIONS

        # Verify Codex permission modes strictly cover default, acceptEdits, bypassPermissions (never plan!).
        self.assertEqual(set(_RESUME_PERMISSIONS.keys()), {"default", "acceptEdits", "bypassPermissions"})
        self.assertNotIn("plan", _RESUME_PERMISSIONS)

        fork_peer_online = {"enabled": False}
        fork_factory = lambda: self.fork_client if fork_peer_online["enabled"] else None
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_fork_client_factory=fork_factory,
        )
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)
        base_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"])

        def queue_3001_task(idx: int, *, perm: str = "bypassPermissions", origin=("codex_sdk_ts", "exec")):
            self.windows = (
                QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
                QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
            )
            s_ms = int((max(self.now, base_ms / 1000.0) + 10) * 1000)
            self.now = s_ms / 1000.0 + 2.0
            tid = _uuid7_for_unix_ms(s_ms, 200 + idx)
            app_id = f"official-bidir-{idx}"
            self.official_gw.add_session(
                app_id,
                provider_id=tid,
                model="gpt-6.3-astra",
                effort="high",
                permission_mode=perm,
                source="session",
            )
            self.official_client._next_discovery = 0
            failed = {
                "turn_id": f"turn-3001-bidir-{idx}",
                "started_at": s_ms / 1000.0 + 0.1,
                "finished_at": s_ms / 1000.0 + 1.0,
                "permission_mode": perm,
                "resets_at": int(self.now + 600),
                "status": "failed",
            }
            _write_rollout(
                self.codex_home,
                tid,
                str(self.project_dir),
                originator=origin[0],
                source=origin[1],
                turns=[failed],
            )
            self.official_gw.running[app_id] = {
                "sessionId": app_id,
                "provider": "codex",
                "startedAt": s_ms,
                "lastSeq": 1,
            }
            self.official_gw.ws_frames_by_session[app_id] = [
                {
                    "sessionId": app_id,
                    "seq": 1,
                    "kind": "complete",
                    "provider": "codex",
                    "aborted": False,
                    "success": False,
                    "exitCode": 1,
                    "actualSessionId": app_id,
                }
            ]
            p_off = self.official_client.poll(self.main_store.read()["cursors"])
            self.official_gw.running.clear()
            sched_3001.record_observations(rec_3001.enrich(p_off))
            return tid, app_id, failed

        # Case A (3001 -> 3102): Peer offline before queue; while offline, 3102 mirror gets explicit permission_mode
        # EQUAL to original ("bypassPermissions"). Because baseline was unverified before outage, reconnecting MUST
        # NOT mask potential peer edits -> transitions to needs_attention ("peer_baseline_unrecoverable"), 0 sends!
        tid_a, app_a, _ = queue_3001_task(1, perm="bypassPermissions")
        self.fork_gw.add_session(
            "fork-mirror-a",
            provider_id=tid_a,
            model="gpt-6.3-astra",
            effort="high",
            permission_mode="bypassPermissions",
            source="session",
        )
        self.fork_client._next_discovery = 0
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        # Still offline after restart -> 0 sends, waiting_quota / peer_session_state_unverified
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_fork_client_factory=fork_factory,
        )
        sched_3001.tick(quota_changed="codex")
        self.assertIsNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        t_a = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_a)
        self.assertEqual(t_a["status"], "waiting_quota")
        self.assertEqual(t_a["reason"], "peer_session_state_unverified")
        self.assertEqual(self.official_gw.received_sends, [])

        # Reconnect 3102 -> unrecoverable non-null peer settings -> needs_attention, 0 sends!
        fork_peer_online["enabled"] = True
        self.now += 120
        sched_3001.tick(quota_changed="codex")
        t_a_after = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_a)
        self.assertEqual(t_a_after["status"], "needs_attention")
        self.assertEqual(t_a_after["reason"], "peer_baseline_unrecoverable")
        self.assertEqual(self.official_gw.received_sends, [])

        # Case B (3001 -> 3102): Thread originally created on 3102 ("cloudcli", "vscode"), continued on 3001 while
        # 3102 was offline, and 3102 deleted its session row (peer is None, created_on_peer=True) -> superseded!
        fork_peer_online["enabled"] = False
        tid_b, app_b, _ = queue_3001_task(2, perm="acceptEdits", origin=("cloudcli", "vscode"))
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        fork_peer_online["enabled"] = True
        sched_3001.tick(quota_changed="codex")
        t_b = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_b)
        self.assertEqual(t_b["status"], "superseded")
        self.assertEqual(self.official_gw.received_sends, [])

        # Case C (3001 -> 3102): Thread created on 3001 ("default" permission mode!), 3102 offline before queue,
        # then 3102 reconnects with untouched passive mirror (None/None/None) -> safely reconstructs baseline,
        # dispatches 1 send with permissionMode="default", and confirms resumed!
        fork_peer_online["enabled"] = False
        tid_c, app_c, failed_c = queue_3001_task(3, perm="default", origin=("codex_sdk_ts", "exec"))
        # Rewrite rollout for "default" permission mode (approval_policy="on-request", workspace-write)
        _write_rollout(
            self.codex_home,
            tid_c,
            str(self.project_dir),
            originator="codex_sdk_ts",
            source="exec",
            turns=[failed_c],
        )
        rollout_c = next(self.codex_home.rglob(f"*{tid_c}.jsonl"))
        rollout_c.write_text(
            rollout_c.read_text(encoding="utf-8").replace('"approval_policy": "never"', '"approval_policy": "on-request"'),
            encoding="utf-8",
        )
        # Re-record with exact "default" permission mode
        with self.main_store.edit() as st:
            st["tasks"].clear()
        self.official_gw.running[app_c] = {"sessionId": app_c, "provider": "codex", "startedAt": int(failed_c["started_at"] * 1000), "lastSeq": 1}
        p_c = self.official_client.poll({"version": 1, "origin": self.official_gw.base_url, "user_id": 1, "baseline_ms": int(failed_c["started_at"] * 1000) - 500, "runs": {}, "terminal_runs": {}})
        self.official_gw.running.clear()
        sched_3001.record_observations(rec_3001.enrich(p_c))

        self.fork_gw.add_session(
            tid_c,
            provider_id=tid_c,
            model=None,
            effort=None,
            permission_mode=None,
            source="provider",
        )
        self.fork_client._next_discovery = 0
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        fork_peer_online["enabled"] = True
        sched_3001.tick(quota_changed="codex")
        t_c_ready = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_c)
        self.assertEqual(t_c_ready["status"], "ready")
        self.assertEqual(t_c_ready["peer_baseline"]["state"], antigravity.PEER_STATE_PRESENT)
        self.assertTrue(t_c_ready["peer_baseline"]["synced"])

        def on_3001_default_send(msg, _seq):
            _write_rollout(
                self.codex_home,
                tid_c,
                str(self.project_dir),
                originator="codex_sdk_ts",
                source="exec",
                turns=[
                    failed_c,
                    {
                        "turn_id": "turn-3001-default-resumed",
                        "started_at": self.now + 0.1,
                        "finished_at": self.now + 0.5,
                        "permission_mode": "default",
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
            rollout_c.write_text(
                rollout_c.read_text(encoding="utf-8").replace('"approval_policy": "never"', '"approval_policy": "on-request"'),
                encoding="utf-8",
            )

        self.official_gw.on_chat_send = on_3001_default_send
        self.assertIsNotNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.official_gw.received_sends), 1)
        self.assertEqual(self.official_gw.received_sends[0]["options"]["permissionMode"], "default")
        self.now += 1.0
        sched_3001.confirm_dispatches(rec_3001.confirm)
        t_c_done = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_c)
        self.assertEqual(t_c_done["status"], "resumed")

        # Case D: Legacy queued task missing peer_baseline (None) in persisted state even if status=="ready":
        # while peer unreachable -> demotes to waiting_quota / peer_session_state_unverified (0 sends);
        # when peer reconnects and mirror is archived -> closes as superseded (0 sends).
        fork_peer_online["enabled"] = False
        tid_leg, app_leg, _ = queue_3001_task(4, perm="bypassPermissions")
        self.fork_gw.add_session(tid_leg, provider_id=tid_leg, archived=True)
        self.fork_client._next_discovery = 0
        self.now += 610
        with self.main_store.edit() as st:
            leg_task = next(t for t in st["tasks"].values() if t["session"]["app_id"] == app_leg)
            leg_task.pop("peer_baseline", None)
            leg_task["status"] = "ready"
            leg_task["next_check_at"] = self.now + 60
        self.assertIsNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.official_gw.received_sends), 1)  # Still only Case C's 1 send!
        leg_after_offline = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_leg)
        self.assertEqual(leg_after_offline["status"], "waiting_quota")
        self.assertEqual(leg_after_offline["reason"], "peer_session_state_unverified")

        fork_peer_online["enabled"] = True
        self.now += 120
        sched_3001.tick(quota_changed="codex")
        leg_after_reconnect = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_leg)
        self.assertEqual(leg_after_reconnect["status"], "superseded")
        self.assertEqual(len(self.official_gw.received_sends), 1)

        # Case E: Explicit single-entry deployment (enable_peer_coordination=False) works without peer client!
        (rec_3001, sched_3001), _ = self._make_pair(
            peer_fork_client_factory=lambda: None,
            enable_peer_coordination=False,
        )
        tid_s, app_s, failed_s = queue_3001_task(5, perm="bypassPermissions")
        t_s_queued = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_s)
        self.assertNotIn("peer_baseline", t_s_queued)
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3001.tick(quota_changed="codex")

        def on_single_send(msg, _seq):
            _write_rollout(
                self.codex_home,
                tid_s,
                str(self.project_dir),
                originator="codex_sdk_ts",
                source="exec",
                turns=[
                    failed_s,
                    {
                        "turn_id": "turn-single-resumed",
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

        self.official_gw.on_chat_send = on_single_send
        self.assertIsNotNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.official_gw.received_sends), 2)
        self.now += 1.0
        sched_3001.confirm_dispatches(rec_3001.confirm)
        t_s_done = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_s)
        self.assertEqual(t_s_done["status"], "resumed")

    def test_observe_fork_dual_entry_missing_official_credential_blocks_until_reconnected_and_token_hardening(self):
        from tests.test_antigravity import quota_frame
        import os
        import time as _real_time

        self.now = _real_time.time()
        token_file = self.root / "fork-dual.jwt"
        token_file.touch(mode=0o600)
        token_file.write_text(_TOKEN_3102 + "\n", encoding="utf-8")

        # Verify token file permission hardening (chmod 0644 invalidates even without mtime/inode change!)
        symlink_token = self.root / "fork-symlink.jwt"
        symlink_token.symlink_to(token_file)
        with patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", symlink_token):
            from cloudcli_autoresume.config import ConfigError
            with self.assertRaises(ConfigError):
                antigravity.fork_client(self.config, authenticated=True)
        os.chmod(token_file, 0o644)
        with patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file):
            with self.assertRaises(ConfigError):
                antigravity.fork_client(self.config, authenticated=True)
        os.chmod(token_file, 0o600)

        agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
        facts_v236 = {
            "status": "verified",
            "identity": ["known-v236-dual"],
            "process": ["boot", 220, 12],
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
        ready_fork_binding.path = self.root / "fork-codex-binding-dual.json"
        ready_fork_binding.path.write_text("{}", encoding="utf-8")

        prod_binding = Mock()
        prod_binding.instance_status.return_value = "verified"

        cfg_dual = replace(
            self.config,
            cloudcli_url=self.official_gw.base_url,
            antigravity_enabled=True,
            codex_auth_file=str(self.auth_file),
            codex_binding_file=str(self.root / "codex-binding-dual.json"),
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
        official_cred = {"value": (None, None)}

        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=make_fork_client),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity.ForkRuntime, "is_orchestrated_worker", return_value=False),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
            patch.object(antigravity, "build_codex_adapter", return_value=codex_adapter),
            patch.object(antigravity, "user_credential", side_effect=lambda: official_cred["value"]),
        ):
            antigravity.observe_fork(cfg_dual, self.fork_store, True, "auto")
            base_ms = self.fork_store.read()["cursors"]["baseline_ms"]

            s_ms = base_ms + 1000
            self.now = s_ms / 1000.0 + 1.5
            tid = _uuid7_for_unix_ms(s_ms, 199)
            app_fork = "fork-dual-session"
            self.fork_gw.add_session(
                app_fork,
                provider_id=tid,
                model="gpt-6.3-astra",
                effort="high",
                permission_mode="bypassPermissions",
                source="session",
            )
            failed_turn = {
                "turn_id": "turn-dual-1",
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
                    "runId": "run-dual-1",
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
                antigravity.observe_fork(cfg_dual, self.fork_store, True, "auto")
            self.fork_gw.recent_terminal.clear()

            # Quota recovers while official 3001 credential is STILL missing -> MUST NOT dispatch (0 sends)!
            self.now += 3610
            agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
            self.windows = (
                QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
                QuotaWindow("codex", "secondary", "weekly", 10080, 51.0, resets_at=self.now + 300000),
            )
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg_dual, self.fork_store, True, "auto")
            self.assertEqual(self.fork_gw.received_sends, [])
            deferred = list(self.fork_store.read()["tasks"].values())[0]
            self.assertEqual(deferred["status"], "waiting_quota")
            self.assertEqual(deferred["reason"], "peer_session_state_unverified")

            # Once official 3001 credential is restored and 3001 confirms no mirror exists -> dispatches 1 send & resumes!
            official_cred["value"] = (_TOKEN_3001, None)
            self.now = deferred["next_check_at"] + 1
            agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)

            def on_dual_send(msg, _seq):
                _write_rollout(
                    self.codex_home,
                    tid,
                    str(self.project_dir),
                    originator="cloudcli",
                    source="vscode",
                    turns=[
                        failed_turn,
                        {
                            "turn_id": "turn-dual-2",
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

            self.fork_gw.on_chat_send = on_dual_send
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg_dual, self.fork_store, True, "auto")
            self.assertEqual(len(self.fork_gw.received_sends), 1)
            self.now += 1.0
            agy_quota = quota_frame(self.now, five_hour=0.8, weekly=0.9)
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg_dual, self.fork_store, True, "auto")
            resumed_task = list(self.fork_store.read()["tasks"].values())[0]
            self.assertEqual(resumed_task["status"], "resumed")
            self.assertEqual(resumed_task["peer_baseline"]["state"], antigravity.PEER_STATE_ABSENT)

    def test_post_review_peer_renewal_lstat_diagnostics_and_status_consistency(self):
        from contextlib import redirect_stdout
        from io import StringIO
        import os
        from cloudcli_autoresume import auth
        from cloudcli_autoresume.__main__ import main
        from cloudcli_autoresume.config import ConfigError
        from tests.test_antigravity import quota_frame

        # 1. DEFAULT_TOKEN_FILE symlink / hardlink (>1) is rejected by user_credential() via lstat()
        real_jwt = self.root / "real-official.jwt"
        real_jwt.touch(mode=0o600)
        real_jwt.write_text("aaa.bbb.ccc\n", encoding="utf-8")
        sym_jwt = self.root / "sym-official.jwt"
        sym_jwt.symlink_to(real_jwt)
        with patch.object(auth, "DEFAULT_TOKEN_FILE", sym_jwt), patch.dict(os.environ, {}, clear=True):
            with self.assertRaises(ConfigError):
                auth.user_credential()
        hard_jwt = self.root / "hard-official.jwt"
        os.link(real_jwt, hard_jwt)
        try:
            with patch.object(auth, "DEFAULT_TOKEN_FILE", real_jwt), patch.dict(os.environ, {}, clear=True):
                with self.assertRaises(ConfigError):
                    auth.user_credential()
        finally:
            hard_jwt.unlink()

        # 2. In-memory X-Refreshed-Token on peer client (when token_file is None / env var) is NOT rolled back!
        renewed_jwt = "renewed.bbb.ccc"
        seen_peer_auth = []

        class RenewingOfficialHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                seen_peer_auth.append(self.headers.get("Authorization"))
                body = json.dumps({"user": {"id": 1}}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("X-Refreshed-Token", renewed_jwt)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        renew_srv = ThreadingHTTPServer(("127.0.0.1", 0), RenewingOfficialHandler)
        threading.Thread(target=renew_srv.serve_forever, daemon=True).start()
        self.addCleanup(renew_srv.server_close)
        self.addCleanup(renew_srv.shutdown)
        renew_url = f"http://127.0.0.1:{renew_srv.server_port}"

        token_file = self.root / "fork-review.jwt"
        token_file.touch(mode=0o600)
        token_file.write_text(_TOKEN_3102 + "\n", encoding="utf-8")
        now = antigravity.time.time()
        agy_quota = quota_frame(now, five_hour=0.8, weekly=0.9)
        facts_v236 = {
            "status": "verified",
            "identity": ["known-v236-rev"],
            "process": ["boot", 230, 13],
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
        ready_fork_binding.check_instance = Mock(return_value=("verified", now))
        ready_fork_binding.instance_scope = Mock(return_value=self.scope)
        ready_fork_binding.same_verified_account = Mock(return_value=True)
        ready_fork_binding.instance_status = Mock(return_value="verified")
        prod_binding = Mock()
        prod_binding.instance_status.return_value = "verified"

        # Test explicit single-entry check_fork (antigravity_enabled=False, no main state.json):
        # MUST still include "scenarios", and single-entry ready task has dispatchable == 1 (no false peer_baseline_unverified)!
        single_root = self.root / "single_state"
        single_main = StateStore(single_root)
        single_fork = antigravity.fork_store(single_main)
        with single_fork.edit() as fs:
            fs["discovery"].update(
                connection="connected",
                fork_runtime="verified",
                fork_version="2.36.0",
                fork_codex_instance_binding="verified",
                strict_resume_ready=True,
                strict_unrestricted_ready=True,
                structured_quota_ready=True,
            )
            fs["snapshots"]["codex:unbound"] = {
                "provider": "codex",
                "scope": None,
                "observed_at": now,
                "status": "available",
                "windows": [
                    {"bucket_id": "codex", "window_id": "primary", "kind": "five_hour", "duration_minutes": 300, "used_percent": 5.0, "remaining": None, "resets_at": now + 18000, "applies_to": [], "reached_type": None},
                    {"bucket_id": "codex", "window_id": "secondary", "kind": "weekly", "duration_minutes": 10080, "used_percent": 15.0, "remaining": None, "resets_at": now + 300000, "applies_to": [], "reached_type": None},
                ],
                "source": "probe",
                "reason": None,
            }
            fs["tasks"]["t-single-ready"] = {
                "task_id": "t-single-ready",
                "status": "ready",
                "reason": "quota_and_session_confirmed",
                "session": {"app_id": "app-s1", "provider": "codex", "permission_mode": "acceptEdits"},
            }
        cfg_single = replace(self.config, state_dir=str(single_root), antigravity_enabled=False)
        auth_client = Mock()
        auth_client.check.return_value = {"authenticated": True, "running": 0, "agent_status_available": False}
        auth_client._get.return_value = agy_quota
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=lambda _c, authenticated=False: auth_client if authenticated else Mock()),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
        ):
            chk_single = antigravity.check_fork(cfg_single, single_fork, query_quota=False)
        self.assertIn("scenarios", chk_single)
        self.assertEqual(chk_single["providers"]["codex"]["dispatchable_tasks"], 1)
        self.assertEqual(chk_single["providers"]["codex"]["task_blocking_reasons"], [])
        self.assertEqual(chk_single["scenarios"]["fork_codex"]["tasks"]["dispatchable"], 1)
        self.assertEqual(chk_single["scenarios"]["fork_codex"]["peer_coordination"], "disabled")

        # 3. Dual-entry (antigravity_enabled=True) where main_store discovery is empty {} (peer never connected):
        # ready task MUST report dispatchable == 0 and surface peer_session_state_unverified in both check & status text!
        cfg_dual_empty = replace(self.config, state_dir=str(single_root), antigravity_enabled=True)
        with single_fork.edit() as fs:
            fs["tasks"]["t-single-ready"]["peer_baseline"] = {
                "state": antigravity.PEER_STATE_ABSENT,
                "synced": False,
                "app_id": None,
                "model": None,
                "effort": None,
                "permission_mode": None,
                "archived": False,
            }
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=lambda _c, authenticated=False: auth_client if authenticated else Mock()),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
        ):
            chk_dual = antigravity.check_fork(cfg_dual_empty, single_fork, query_quota=False)
        self.assertEqual(chk_dual["providers"]["codex"]["dispatchable_tasks"], 0)
        self.assertIn("peer_session_state_unverified", chk_dual["providers"]["codex"]["task_blocking_reasons"])
        self.assertEqual(chk_dual["scenarios"]["fork_codex"]["tasks"]["dispatchable"], 0)
        self.assertIn("peer_session_state_unverified", chk_dual["scenarios"]["fork_codex"]["tasks"]["task_blocking_reasons"])

        cfg_file = self.root / "status-cfg.json"
        cfg_file.write_text(
            json.dumps({"state_dir": str(single_root), "antigravity_enabled": True}),
            encoding="utf-8",
        )
        status_buf = StringIO()
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
            redirect_stdout(status_buf),
        ):
            self.assertEqual(main(["--config", str(cfg_file), "status", "--instance", "antigravity"]), 0)
        status_text = status_buf.getvalue()
        self.assertIn("任务暂缓 peer_session_state_unverified", status_text)
        self.assertIn("[codex] 自动续跑 就绪", status_text)
        self.assertNotIn("可派发 1", status_text)

        # 4. Verify observe_fork peer client retains in-memory X-Refreshed-Token across calls when token_file is None!
        cfg_renew = replace(
            self.config,
            state_dir=str(single_root),
            cloudcli_url=renew_url,
            antigravity_enabled=True,
            codex_auth_file=str(self.auth_file),
            codex_binding_file=str(self.root / "codex-binding-rev.json"),
            wechat_enabled=False,
        )
        captured_clients = []
        orig_cap = antigravity.capture_peer_codex_baseline

        def spy_capture(get_peer, sess):
            c1 = get_peer()
            c1._get("/api/auth/user")
            c2 = get_peer()
            c2._get("/api/auth/user")
            captured_clients.append((c1, c2))
            return orig_cap(lambda: None, sess)

        def make_f_client(_cfg, authenticated=False):
            c = self.fork_gw.make_client()
            if not authenticated:
                c._user_headers = {}
                c._user_token = None
            else:
                orig_g = c._get
                c._get = lambda path, **kw: (
                    agy_quota if path.startswith("/api/providers/quota?provider=antigravity") else orig_g(path, **kw)
                )
            return c

        with single_fork.edit() as fs:
            fs["tasks"].clear()
            fs["cursors"] = {}
        self.now = now
        with (
            patch.object(antigravity, "ANTIGRAVITY_TOKEN_FILE", token_file),
            patch.object(antigravity, "fork_client", side_effect=make_f_client),
            patch.object(antigravity.ForkRuntime, "inspect", return_value=facts_v236),
            patch.object(antigravity.ForkRuntime, "is_orchestrated_worker", return_value=False),
            patch.object(antigravity, "build_official_codex_binding", return_value=prod_binding),
            patch.object(antigravity, "build_fork_codex_binding", return_value=ready_fork_binding),
            patch.object(antigravity, "build_codex_adapter", return_value=CodexAdapter(probe=self._quota_probe, clock=lambda: self.now)),
            patch.object(antigravity, "user_credential", return_value=("initial.bbb.ccc", None)),
            patch.object(antigravity, "capture_peer_codex_baseline", side_effect=spy_capture),
        ):
            antigravity.observe_fork(cfg_renew, single_fork, True, "auto")
            s_ms = single_fork.read()["cursors"]["baseline_ms"] + 1000
            self.now = s_ms / 1000.0 + 1.0
            tid_r = _uuid7_for_unix_ms(s_ms, 240)
            self.fork_gw.add_session("fork-ren", provider_id=tid_r, model="gpt-6.3-astra", effort="high", permission_mode="acceptEdits", source="session")
            _write_rollout(self.codex_home, tid_r, str(self.project_dir), originator="cloudcli", source="vscode", turns=[{"turn_id": "tr-1", "started_at": s_ms / 1000.0, "finished_at": s_ms / 1000.0 + 0.5, "permission_mode": "acceptEdits", "resets_at": int(self.now + 3600), "status": "failed"}])
            self.fork_gw.recent_terminal = [{"sessionId": "fork-ren", "provider": "codex", "startedAt": s_ms, "completedAt": s_ms + 500, "lastSeq": 1, "runId": "run-ren"}]
            self.fork_gw.replay_after_by_session["fork-ren"] = 0
            self.fork_gw.ws_frames_by_session["fork-ren"] = [{"sessionId": "fork-ren", "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": "fork-ren", "streamEpoch": self.fork_gw.stream_epoch}]
            with patch("cloudcli_autoresume.antigravity.time.time", side_effect=lambda: self.now):
                antigravity.observe_fork(cfg_renew, single_fork, True, "auto")
        self.assertEqual(len(captured_clients), 1)
        self.assertIs(captured_clients[0][0], captured_clients[0][1])
        self.assertEqual(seen_peer_auth[:2], ["Bearer initial.bbb.ccc", f"Bearer {renewed_jwt}"])

    def test_peer_identity_replacement_simulate_passive_merge_and_peer_created_unverified_baseline(self):
        import pathlib

        # 1. Production CloudCLI sessions.db.js contract check: passive disk sync createSession always sets
        # session_id == providerSessionId (so peer.app_id == provider_id for genuine passive mirrors).
        for prod_db_js in (
            pathlib.Path("/home/research/services/cloudcli-antigravity/app/dist-server/server/modules/database/repositories/sessions.db.js"),
            pathlib.Path("/home/research/.nvm/versions/node/v22.23.4/lib/node_modules/@cloudcli-ai/cloudcli/dist-server/server/modules/database/repositories/sessions.db.js"),
        ):
            if prod_db_js.exists():
                src = prod_db_js.read_text(encoding="utf-8")
                self.assertIn("createSession(providerSessionId", src)
                self.assertIn(".run(providerSessionId, provider, providerSessionId", src)

        fork_peer_online = {"enabled": True}
        official_peer_online = {"enabled": True}
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_fork_client_factory=lambda: self.fork_client if fork_peer_online["enabled"] else None,
            peer_official_client_factory=lambda: self.official_client if official_peer_online["enabled"] else None,
        )
        b_3001 = self.official_client.poll({})
        b_3102 = self.fork_client.poll({})
        sched_3001.record_observations(b_3001)
        sched_3102.record_observations(b_3102)
        base_ms = max(b_3001.cursors["baseline_ms"], b_3102.cursors["baseline_ms"])

        # 2. Passive mirror row on peer (baseline app_id == provider_id) replaced/merged into a new web app_id,
        # tested via BOTH simulate() and dispatch_next(), plus malformed legacy present baseline missing app_id!
        s1_ms = base_ms + 2000
        self.now = s1_ms / 1000.0 + 2.0
        tid_pm = _uuid7_for_unix_ms(s1_ms, 301)
        fork_pm = "fork-pm-1"
        self.fork_gw.add_session(
            fork_pm, provider_id=tid_pm, model="gpt-6.3-astra", effort="high", permission_mode="bypassPermissions", source="session",
        )
        # Passive mirror on 3001 has app_id == tid_pm!
        self.official_gw.add_session(tid_pm, provider_id=tid_pm, source="provider")
        self.fork_client._next_discovery = 0
        self.official_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        _write_rollout(
            self.codex_home,
            tid_pm,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[{"turn_id": "t-pm-1", "started_at": s1_ms / 1000.0 + 0.1, "finished_at": s1_ms / 1000.0 + 0.9, "permission_mode": "bypassPermissions", "resets_at": int(self.now + 600), "status": "failed"}],
        )
        self.fork_gw.recent_terminal = [{"sessionId": fork_pm, "provider": "codex", "startedAt": s1_ms, "completedAt": s1_ms + 900, "lastSeq": 1, "runId": "r-pm-1"}]
        self.fork_gw.replay_after_by_session[fork_pm] = 0
        self.fork_gw.ws_frames_by_session[fork_pm] = [{"sessionId": fork_pm, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": fork_pm, "streamEpoch": self.fork_gw.stream_epoch}]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        self.fork_gw.recent_terminal.clear()

        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3102.tick(quota_changed="codex")
        pm_ready = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_pm)
        self.assertEqual(pm_ready["status"], "ready")
        self.assertEqual(pm_ready["peer_baseline"]["app_id"], tid_pm)

        # Replace passive mirror row tid_pm with "merged-web-app-id" after ready, then call simulate():
        # Must NOT raise CloudCLIError on redirect, must NOT send, must close as superseded / peer_session_replaced!
        self.official_gw.sessions.pop(tid_pm)
        self.official_gw.add_session("merged-web-app-id", provider_id=tid_pm, source="provider")
        sim_called = []
        self.assertIsNone(sched_3102.simulate(pm_ready["task_id"], lambda *a: sim_called.append(a) or True))
        self.assertEqual(sim_called, [])
        pm_closed = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_pm)
        self.assertIsNone(pm_closed["dispatch"])
        self.assertEqual(pm_closed["status"], "superseded")
        self.assertEqual(pm_closed["reason"], "peer_session_replaced")

        # Malformed legacy present baseline missing app_id -> dispatchable=0 and needs_attention / peer_session_identity_unverified!
        s_mal_ms = int((self.now + 10) * 1000)
        self.now = s_mal_ms / 1000.0 + 2.0
        tid_mal = _uuid7_for_unix_ms(s_mal_ms, 302)
        fork_mal = "fork-mal-present"
        self.fork_gw.add_session(fork_mal, provider_id=tid_mal, model="gpt-6.3-astra", effort="high", permission_mode="acceptEdits", source="session")
        self.official_gw.add_session("prod-mal-1", provider_id=tid_mal, source="provider")
        self.fork_client._next_discovery = 0
        self.official_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        _write_rollout(
            self.codex_home,
            tid_mal,
            str(self.project_dir),
            originator="cloudcli",
            source="vscode",
            turns=[{"turn_id": "t-mal-1", "started_at": s_mal_ms / 1000.0 + 0.1, "finished_at": s_mal_ms / 1000.0 + 0.9, "permission_mode": "acceptEdits", "resets_at": int(self.now + 600), "status": "failed"}],
        )
        self.fork_gw.recent_terminal = [{"sessionId": fork_mal, "provider": "codex", "startedAt": s_mal_ms, "completedAt": s_mal_ms + 900, "lastSeq": 1, "runId": "r-mal-1"}]
        self.fork_gw.replay_after_by_session[fork_mal] = 0
        self.fork_gw.ws_frames_by_session[fork_mal] = [{"sessionId": fork_mal, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": fork_mal, "streamEpoch": self.fork_gw.stream_epoch}]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        self.fork_gw.recent_terminal.clear()
        with self.fork_store.edit() as fs:
            t_mal = next(t for t in fs["tasks"].values() if t["session"]["app_id"] == fork_mal)
            t_mal["peer_baseline"] = {"synced": True, "app_id": None}
            t_mal["status"] = "ready"
            t_mal["next_check_at"] = self.now + 600
        self.assertFalse(antigravity.is_verified_peer_baseline({"synced": True, "app_id": None}))
        self.assertIsNone(
            sched_3102.dispatch_next(
                lambda _: True,
                lambda s, c: self.fork_client.send_resume(s, c, verify_turn=rec_3102.verify_turn),
            )
        )
        t_mal_done = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == fork_mal)
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertIsNone(t_mal_done["dispatch"])
        self.assertEqual(t_mal_done["status"], "needs_attention")
        self.assertEqual(t_mal_done["reason"], "peer_session_identity_unverified")

        # 3. Exact Counterexample 2 (3001 resuming a thread created on 3102 ("cloudcli", "vscode"), default permission,
        # 3102 offline before queue -> unverified baseline, reconnects with 3102 row present & None/None/None):
        # MUST NOT auto-resume -> 0 sends, no dispatch, needs_attention / peer_baseline_unrecoverable!
        fork_peer_online["enabled"] = False
        s2_ms = int((self.now + 10) * 1000)
        self.now = s2_ms / 1000.0 + 2.0
        tid_ce2 = _uuid7_for_unix_ms(s2_ms, 303)
        app_3001_ce2 = "official-ce2-peer-origin"
        self.official_gw.add_session(
            app_3001_ce2, provider_id=tid_ce2, model="gpt-6.3-astra", effort="high", permission_mode="default", source="session",
        )
        self.official_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        failed_ce2 = {"turn_id": "t-ce2-1", "started_at": s2_ms / 1000.0 + 0.1, "finished_at": s2_ms / 1000.0 + 1.0, "permission_mode": "default", "resets_at": int(self.now + 600), "status": "failed"}
        _write_rollout(
            self.codex_home, tid_ce2, str(self.project_dir), originator="cloudcli", source="vscode", turns=[failed_ce2],
        )
        rollout_ce2 = next(self.codex_home.rglob(f"*{tid_ce2}.jsonl"))
        rollout_ce2.write_text(rollout_ce2.read_text(encoding="utf-8").replace('"approval_policy": "never"', '"approval_policy": "on-request"'), encoding="utf-8")
        self.official_gw.running[app_3001_ce2] = {"sessionId": app_3001_ce2, "provider": "codex", "startedAt": s2_ms, "lastSeq": 1}
        self.official_gw.ws_frames_by_session[app_3001_ce2] = [{"sessionId": app_3001_ce2, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": app_3001_ce2}]
        p_ce2 = self.official_client.poll(self.main_store.read()["cursors"])
        self.official_gw.running.clear()
        sched_3001.record_observations(rec_3001.enrich(p_ce2))

        self.assertTrue(rec_3001.created_on_peer(rec_3001.session(app_3001_ce2)))
        self.fork_gw.add_session(tid_ce2, provider_id=tid_ce2, model=None, effort=None, permission_mode=None, source="provider")
        self.fork_client._next_discovery = 0

        # Restart sidecar, reconnect 3102, recover quota -> MUST transition to needs_attention / peer_baseline_unrecoverable!
        fork_peer_online["enabled"] = True
        (rec_3001, sched_3001), (rec_3102, sched_3102) = self._make_pair(
            peer_fork_client_factory=lambda: self.fork_client if fork_peer_online["enabled"] else None,
            peer_official_client_factory=lambda: self.official_client if official_peer_online["enabled"] else None,
        )
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3001.tick(quota_changed="codex")
        self.assertIsNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        t_ce2_done = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_3001_ce2)
        self.assertEqual(self.official_gw.received_sends, [])
        self.assertIsNone(t_ce2_done["dispatch"])
        self.assertEqual(t_ce2_done["status"], "needs_attention")
        self.assertEqual(t_ce2_done["reason"], "peer_baseline_unrecoverable")

        # 4. Reverse Counterexample 2 (3102 resuming a thread created on 3001 ("codex_sdk_ts", "exec") while 3001 was
        # offline before queue, reconnecting to 3001 row with None/None/None) -> 0 sends, needs_attention!
        official_peer_online["enabled"] = False
        s3_ms = int((self.now + 10) * 1000)
        self.now = s3_ms / 1000.0 + 2.0
        tid_ce2_rev = _uuid7_for_unix_ms(s3_ms, 304)
        app_fork_ce2 = "fork-ce2-peer-origin"
        self.fork_gw.add_session(app_fork_ce2, provider_id=tid_ce2_rev, model="gpt-6.3-astra", effort="high", permission_mode="bypassPermissions", source="session")
        self.fork_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        _write_rollout(
            self.codex_home, tid_ce2_rev, str(self.project_dir), originator="codex_sdk_ts", source="exec",
            turns=[{"turn_id": "t-ce2-rev-1", "started_at": s3_ms / 1000.0 + 0.1, "finished_at": s3_ms / 1000.0 + 0.9, "permission_mode": "bypassPermissions", "resets_at": int(self.now + 600), "status": "failed"}],
        )
        self.fork_gw.recent_terminal = [{"sessionId": app_fork_ce2, "provider": "codex", "startedAt": s3_ms, "completedAt": s3_ms + 900, "lastSeq": 1, "runId": "r-ce2-rev"}]
        self.fork_gw.replay_after_by_session[app_fork_ce2] = 0
        self.fork_gw.ws_frames_by_session[app_fork_ce2] = [{"sessionId": app_fork_ce2, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": app_fork_ce2, "streamEpoch": self.fork_gw.stream_epoch}]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        self.fork_gw.recent_terminal.clear()
        self.official_gw.add_session(tid_ce2_rev, provider_id=tid_ce2_rev, source="provider")
        official_peer_online["enabled"] = True
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3102.tick(quota_changed="codex")
        t_rev = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_ce2)
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertIsNone(t_rev["dispatch"])
        self.assertEqual(t_rev["status"], "needs_attention")
        self.assertEqual(t_rev["reason"], "peer_baseline_unrecoverable")

        # 5. Self-created thread with missing pre-wait baseline where peer row has app_id != provider_id (app-allocated
        # row with omitted None/None/None settings, NOT passive sessionsDb.createSession) -> needs_attention!
        official_peer_online["enabled"] = False
        s4_ms = int((self.now + 10) * 1000)
        self.now = s4_ms / 1000.0 + 2.0
        tid_nonpassive = _uuid7_for_unix_ms(s4_ms, 305)
        app_fork_np = "fork-self-nonpassive-peer"
        self.fork_gw.add_session(app_fork_np, provider_id=tid_nonpassive, model="gpt-6.3-astra", effort="high", permission_mode="acceptEdits", source="session")
        self.fork_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        _write_rollout(
            self.codex_home, tid_nonpassive, str(self.project_dir), originator="cloudcli", source="vscode",
            turns=[{"turn_id": "t-np-1", "started_at": s4_ms / 1000.0 + 0.1, "finished_at": s4_ms / 1000.0 + 0.9, "permission_mode": "acceptEdits", "resets_at": int(self.now + 600), "status": "failed"}],
        )
        self.fork_gw.recent_terminal = [{"sessionId": app_fork_np, "provider": "codex", "startedAt": s4_ms, "completedAt": s4_ms + 900, "lastSeq": 1, "runId": "r-np"}]
        self.fork_gw.replay_after_by_session[app_fork_np] = 0
        self.fork_gw.ws_frames_by_session[app_fork_np] = [{"sessionId": app_fork_np, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": app_fork_np, "streamEpoch": self.fork_gw.stream_epoch}]
        sched_3102.record_observations(rec_3102.enrich(self.fork_client.poll(self.fork_store.read()["cursors"])))
        self.fork_gw.recent_terminal.clear()
        self.official_gw.add_session("custom-3001-web-uuid", provider_id=tid_nonpassive, source="provider")
        official_peer_online["enabled"] = True
        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3102.tick(quota_changed="codex")
        t_np = next(t for t in self.fork_store.read()["tasks"].values() if t["session"]["app_id"] == app_fork_np)
        self.assertEqual(self.fork_gw.received_sends, [])
        self.assertIsNone(t_np["dispatch"])
        self.assertEqual(t_np["status"], "needs_attention")
        self.assertEqual(t_np["reason"], "peer_baseline_unrecoverable")

        # 6. Verified cross-entry shared thread (created on 3102, continued on 3001 while 3102 IS online at queue time
        # so present baseline IS verified!) MUST still legitimately resume once on 3001 (no over-blocking)!
        s5_ms = int((self.now + 10) * 1000)
        self.now = s5_ms / 1000.0 + 2.0
        tid_shared_ok = _uuid7_for_unix_ms(s5_ms, 306)
        app_3001_shared = "official-shared-verified"
        app_3102_orig = "fork-orig-creator-uuid"
        self.official_gw.add_session(app_3001_shared, provider_id=tid_shared_ok, model="gpt-6.3-astra", effort="high", permission_mode="acceptEdits", source="session")
        self.fork_gw.add_session(app_3102_orig, provider_id=tid_shared_ok, model="gpt-6.3-astra", effort="medium", permission_mode="acceptEdits", source="session")
        self.official_client._next_discovery = 0
        self.fork_client._next_discovery = 0
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 100.0, resets_at=self.now + 600),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        failed_sh = {"turn_id": "t-sh-1", "started_at": s5_ms / 1000.0 + 0.1, "finished_at": s5_ms / 1000.0 + 1.0, "permission_mode": "acceptEdits", "resets_at": int(self.now + 600), "status": "failed"}
        _write_rollout(
            self.codex_home, tid_shared_ok, str(self.project_dir), originator="cloudcli", source="vscode", turns=[failed_sh],
        )
        self.official_gw.running[app_3001_shared] = {"sessionId": app_3001_shared, "provider": "codex", "startedAt": s5_ms, "lastSeq": 1}
        self.official_gw.ws_frames_by_session[app_3001_shared] = [{"sessionId": app_3001_shared, "seq": 1, "kind": "complete", "provider": "codex", "aborted": False, "success": False, "exitCode": 1, "actualSessionId": app_3001_shared}]
        p_sh = self.official_client.poll(self.main_store.read()["cursors"])
        self.official_gw.running.clear()
        sched_3001.record_observations(rec_3001.enrich(p_sh))

        self.now += 610
        self.windows = (
            QuotaWindow("codex", "primary", "five_hour", 300, 0.0, resets_at=self.now + 18000),
            QuotaWindow("codex", "secondary", "weekly", 10080, 20.0, resets_at=self.now + 300000),
        )
        sched_3001.tick(quota_changed="codex")

        def on_shared_send(msg, _seq):
            _write_rollout(
                self.codex_home, tid_shared_ok, str(self.project_dir), originator="cloudcli", source="vscode",
                turns=[failed_sh, {"turn_id": "t-sh-2", "started_at": self.now + 0.1, "finished_at": self.now + 0.5, "permission_mode": msg["options"]["permissionMode"], "model": msg["options"]["model"], "effort": msg["options"]["effort"], "user_message": msg["content"], "work_started": True, "five_hour_pct": 1.0, "weekly_pct": 20.0, "status": "completed"}],
            )

        self.official_gw.on_chat_send = on_shared_send
        self.assertIsNotNone(
            sched_3001.dispatch_next(
                lambda _: True,
                lambda s, c: self.official_client.send_resume(s, c, verify_turn=rec_3001.verify_turn),
            )
        )
        self.assertEqual(len(self.official_gw.received_sends), 1)
        self.now += 1.0
        sched_3001.confirm_dispatches(rec_3001.confirm)
        t_sh_done = next(t for t in self.main_store.read()["tasks"].values() if t["session"]["app_id"] == app_3001_shared)
        self.assertEqual(t_sh_done["status"], "resumed")

        # 7. Worktree / symlink project_path divergence across entries + fail-closed origin_verified_self default:
        # Even when 3001 reports project_path="/worktree/branch-a" while 3102 groups the same provider_id under
        # main repo self.project_dir, find_session_by_provider_id MUST locate the peer row (never fail-open as absent!).
        wt_tid = _uuid7_for_unix_ms(int((self.now + 10) * 1000), 307)
        self.fork_gw.add_session("fork-wt-grouped", provider_id=wt_tid, archived=True)
        found_wt = self.fork_client.find_session_by_provider_id(
            "codex", wt_tid, str(self.project_dir / "worktrees" / "branch-a"),
        )
        self.assertIsNotNone(found_wt)
        self.assertEqual(found_wt.app_id, "fork-wt-grouped")
        self.assertTrue(found_wt.archived)

        # Calling reconcile_peer_codex_session without origin_verified_self=True fails closed on unverified baseline.
        unverified_base = {"state": antigravity.PEER_STATE_UNVERIFIED, "unverified": True}
        sample_sess = rec_3001.session(app_3001_shared)
        self.assertEqual(
            antigravity.reconcile_peer_codex_session(
                lambda: self.fork_client,
                replace(sample_sess, provider_id=_uuid7_for_unix_ms(int((self.now + 20) * 1000), 308)),
                unverified_base,
            ),
            "peer_baseline_unrecoverable",
        )


if __name__ == "__main__":
    unittest.main()
