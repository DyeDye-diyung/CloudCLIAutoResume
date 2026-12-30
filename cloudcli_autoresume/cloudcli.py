"""CloudCLI discovery, observation, and native Codex resume."""

from __future__ import annotations

import json
import logging
import time
from collections import Counter
from http.client import HTTPException
from dataclasses import dataclass, field
from typing import Literal
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

from websockets.exceptions import InvalidStatus, WebSocketException
from websockets.sync.client import ClientConnection, connect

from .auth import valid_jwt
from .providers.base import RunEvent, Session

_PAGE_SIZE = 100
_MAX_HTTP_BYTES = 16 * 1024 * 1024
_MAX_SEQ = (1 << 53) - 1  # JavaScript's maximum safe integer
_WS_WINDOW = 0.15
_WS_FRAME_LIMIT = 1024
_WS_REPLAY_FRAME_LIMIT = 6144
_WS_REPLAY_RETENTION_MS = 30_000
_PROVIDERS = frozenset({"claude", "codex", "cursor", "opencode"})
_FORK_OBSERVED_PROVIDERS = frozenset({"antigravity", "codex"})
_RESUME_SERVER_VERSION = "1.37.11"
_RESUME_SERVER_VERSIONS = frozenset({"1.37.11", "1.37.13"})
# The normal-turn path also supports the 1.37.15 registry, catalog and SDK
# selection contract. Keep quota-interruption version eligibility unchanged.
_WAKE_SERVER_VERSIONS = _RESUME_SERVER_VERSIONS | {"1.37.15"}
_MIN_FORK_CODEX_VERSION = (2, 32, 0)
_MAX_FORK_MAJOR_VERSION = 3
_RESUME_PERMISSIONS = {
    "default": ("workspace-write", "on-request"),
    "acceptEdits": ("workspace-write", "never"),
    "bypassPermissions": ("danger-full-access", "never"),
}


def _fork_codex_version_supported(version: object) -> bool:
    if not isinstance(version, str):
        return False
    parts = version.split(".")
    if len(parts) != 3 or any(not part.isdigit() for part in parts):
        return False
    parsed = tuple(int(part) for part in parts)
    return _MIN_FORK_CODEX_VERSION <= parsed < (_MAX_FORK_MAJOR_VERSION, 0, 0)

# The websocket library logs headers and conversation frames at DEBUG level.
_WS_LOG = logging.Logger("cloudcli-autoresume.transport", level=logging.CRITICAL + 1)


class CloudCLIError(RuntimeError):
    """A sanitized read-only endpoint or observation failure."""

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


@dataclass
class ObservationBatch:
    cursors: dict
    events: list[RunEvent]
    discovery: dict


@dataclass(frozen=True)
class ResumeReceipt:
    status: Literal["accepted", "conflict", "rejected", "not_sent", "ambiguous"]
    reason: str


@dataclass(frozen=True)
class _Running:
    provider: str
    started_ms: int
    last_seq: int
    background_only: bool
    background_active: bool
    external: bool
    registry_id: str | None = None


@dataclass(frozen=True)
class _RecentTerminal:
    provider: str
    started_ms: int
    completed_ms: int
    last_seq: int
    registry_id: str


@dataclass
class _Cursor:
    provider: str
    started_ms: int
    last_seq: int | None
    coverage: bool
    terminal: bool = False
    registry_id: str | None = None
    stream_epoch: str | None = None
    completed_replay: bool = False
    expected_last_seq: int = 0
    replay_deadline_ms: int | None = None

    @property
    def run_id(self) -> str:
        return self.registry_id or f"cloudcli:{self.started_ms}"

    def serialize(self) -> dict:
        result = {
            "provider": self.provider,
            "started_ms": self.started_ms,
            "last_seq": self.last_seq,
            "coverage": self.coverage,
            "terminal": self.terminal,
        }
        if self.registry_id is not None:
            result.update(registry_id=self.registry_id, stream_epoch=self.stream_epoch)
        if self.completed_replay:
            result.update(
                completed_replay=True,
                expected_last_seq=self.expected_last_seq,
            )
            if self.replay_deadline_ms is not None:
                result["replay_deadline_ms"] = self.replay_deadline_ms
        return result


@dataclass
class _Subscription:
    requested_seq: int
    expected_seq: int
    deadline: float
    replay_through: int | None = None
    allow_completed: bool = False
    current_run_scope: bool = False


@dataclass
class _Poll:
    running: dict[str, _Running]
    cursors: dict[str, _Cursor]
    events: list[RunEvent] = field(default_factory=list)
    gaps: set[tuple[str, str]] = field(default_factory=set)
    sessions: dict[str, Session | None] = field(default_factory=dict)
    unresolved_events: int = 0


def _object(value: object) -> dict:
    if not isinstance(value, dict):
        raise CloudCLIError("CloudCLI returned an invalid object")
    return value


def _text(value: object) -> str:
    if not isinstance(value, str) or not value or value != value.strip():
        raise CloudCLIError("CloudCLI omitted a required identifier")
    return value


def _optional_text(value: object) -> str | None:
    return _text(value) if value is not None else None


def _list(value: object) -> list:
    if not isinstance(value, list):
        raise CloudCLIError("CloudCLI returned an invalid list")
    return value


def _bool(value: object) -> bool:
    if type(value) is not bool:
        raise CloudCLIError("CloudCLI returned an invalid status")
    return value


def _sequence(value: object) -> int:
    if type(value) is not int or not 0 <= value < _MAX_SEQ:
        raise CloudCLIError("CloudCLI returned an invalid sequence or timestamp")
    return value


def _segment(identifier: str) -> str:
    if identifier in {".", ".."}:
        raise CloudCLIError("Invalid CloudCLI path identifier")
    return quote(_text(identifier), safe="")


class CloudCLIClient:
    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        agent_key: str | None = None,
        timeout: float = 5,
        discovery_interval: float = 45,
        on_renewal=None,
        *,
        antigravity_fork: bool = False,
        research_wake: bool = False,
        exclude_session=None,
    ):
        try:
            url = urlsplit(base_url)
            port = url.port
        except ValueError:
            raise CloudCLIError("Invalid CloudCLI base URL") from None
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or port == 0
            or url.username is not None
            or url.password is not None
            or url.path not in {"", "/"}
            or url.query
            or url.fragment
        ):
            raise CloudCLIError("CloudCLI base URL must be an HTTP(S) origin")
        if url.scheme == "http" and url.hostname not in {"localhost", "127.0.0.1", "::1"}:
            raise CloudCLIError("CloudCLI requires HTTPS outside loopback")

        self._base_url = urlunsplit((url.scheme, url.netloc, "", "", ""))
        ws_scheme = "wss" if url.scheme == "https" else "ws"
        self._ws_url = urlunsplit((ws_scheme, url.netloc, "/ws", "", ""))
        self._user_headers = {"Authorization": f"Bearer {token}"} if token else {}
        self._user_token = token
        self._on_renewal = on_renewal
        self._agent_headers = {"X-API-Key": agent_key} if agent_key else {}
        self._timeout = timeout
        self._antigravity_fork = antigravity_fork
        self._server_versions = _WAKE_SERVER_VERSIONS if research_wake else _RESUME_SERVER_VERSIONS
        self._exclude_session = exclude_session
        self._observed_providers = _FORK_OBSERVED_PROVIDERS if antigravity_fork else _PROVIDERS
        self._discovery_interval = discovery_interval
        self._next_discovery = 0.0
        self._user_id: int | None = None
        self._session_locations: dict[str, tuple[str, str]] = {}
        self._project_paths: dict[str, str] = {}
        self._orchestrated_sessions: set[str] = set()
        self._provider_id_index: dict[tuple[str, str], str] = {}
        self._discovery: dict = {}
        self._opener = build_opener(ProxyHandler({}), _NoRedirect())
        self._ws: ClientConnection | None = None
        self._next_connect = 0.0
        self._subscriptions: dict[str, _Subscription] = {}
        self._attached_sessions: set[str] = set()

    def _get(self, path: str, *, agent: bool = False, timeout: float | None = None) -> object:
        headers = self._agent_headers if agent else self._user_headers
        request = Request(
            self._base_url + path,
            headers={"Accept": "application/json", **headers},
            method="GET",
        )
        return self._request_json(request, renew=not agent, timeout=timeout)

    def login(self, username: str, password: str) -> str:
        if urlsplit(self._base_url).hostname not in {"127.0.0.1", "::1"}:
            raise CloudCLIError("CloudCLI login requires a numeric loopback address")
        request = Request(
            self._base_url + "/api/auth/login",
            data=json.dumps({"username": username, "password": password}).encode(),
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method="POST",
        )
        response = _object(self._request_json(request, renew=False))
        token = response.get("token")
        if response.get("success") is not True or not valid_jwt(token):
            raise CloudCLIError("CloudCLI login returned an invalid response")
        return token

    def _request_json(self, request: Request, *, renew: bool, timeout: float | None = None) -> object:
        method = request.get_method()
        try:
            with self._opener.open(request, timeout=timeout or self._timeout) as response:
                payload = response.read(_MAX_HTTP_BYTES + 1)
                renewed = response.headers.get("X-Refreshed-Token") if renew else None
        except HTTPError as exc:
            status = exc.code
            expired = status == 401 and exc.headers.get("X-Auth-Error") == "session-expired"
            exc.close()
            reason = "CloudCLI JWT expired; run login" if expired else f"CloudCLI {method} returned HTTP {status}"
            raise CloudCLIError(reason, status) from None
        except (HTTPException, OSError, URLError, ValueError):
            raise CloudCLIError(f"CloudCLI {method} connection failed") from None
        if len(payload) > _MAX_HTTP_BYTES:
            raise CloudCLIError(f"CloudCLI {method} response exceeded the size limit")
        try:
            result = json.loads(payload)
        except (ValueError, RecursionError):
            raise CloudCLIError(f"CloudCLI {method} returned invalid JSON") from None
        if self._user_token and renewed != self._user_token and valid_jwt(renewed):
            if self._on_renewal:
                self._on_renewal(self._user_token, renewed)
            self._user_token = renewed
            self._user_headers["Authorization"] = f"Bearer {renewed}"
        return result

    def _data(self, path: str) -> dict:
        envelope = _object(self._get(path))
        if envelope.get("success") is not True:
            raise CloudCLIError("CloudCLI GET returned an invalid success envelope")
        return _object(envelope.get("data"))

    def _discover(self) -> dict:
        # Without skipSynchronization CloudCLI imports sessions and updates its
        # own database even though the request uses GET.
        projects = _list(
            self._get(f"/api/projects?skipSynchronization=1&sessionsLimit={_PAGE_SIZE}")
        )
        project_ids: set[str] = set()
        sessions: dict[str, tuple[str, str]] = {}
        orchestrated: set[str] = set()
        paths = {}
        for project in projects:
            page = _object(project)
            project_id = _text(page.get("projectId"))
            if project_id in project_ids:
                raise CloudCLIError("CloudCLI returned a duplicate project")
            project_ids.add(project_id)
            paths[project_id] = _text(page.get("path"))
            offset = 0
            while True:
                if page.get("projectId") != project_id:
                    raise CloudCLIError("CloudCLI returned a different project ID")
                rows = _list(page.get("sessions"))
                meta = _object(page.get("sessionMeta"))
                for item in rows:
                    row = _object(item)
                    app_id = _text(row.get("id"))
                    mapping = (project_id, _text(row.get("provider")))
                    if app_id in sessions and sessions[app_id] != mapping:
                        raise CloudCLIError("CloudCLI returned conflicting app session mappings")
                    sessions[app_id] = mapping
                    if row.get("orchestrationParentSessionId"):
                        orchestrated.add(app_id)
                if not _bool(meta.get("hasMore")):
                    break
                total = _sequence(meta.get("total"))
                if not rows or offset + len(rows) >= total:
                    raise CloudCLIError("CloudCLI project pagination did not advance")
                offset += len(rows)
                query = urlencode({"limit": _PAGE_SIZE, "offset": offset})
                page = _object(
                    self._get(f"/api/projects/{_segment(project_id)}/sessions?{query}")
                )
        by_provider = Counter(provider for _, provider in sessions.values())
        self._session_locations = sessions
        self._project_paths = paths
        self._orchestrated_sessions = orchestrated
        return {
            "projects": len(project_ids),
            "sessions": len(sessions),
            "providers": sorted(by_provider),
            "sessions_by_provider": dict(by_provider),
        }

    def _running_snapshot(self) -> tuple[dict[str, _Running], dict[str, _RecentTerminal]]:
        payload = self._data("/api/providers/sessions/running")
        result = {}
        for item in _list(payload.get("sessions")):
            row = _object(item)
            app_id = _text(row.get("sessionId"))
            background = _bool(row.get("background", False))
            tasks = _list(row.get("tasks", []))
            provider = _text(row.get("provider"))
            external = row.get("canInterrupt") is False and not background
            registry_id = None
            if self._antigravity_fork and provider in _FORK_OBSERVED_PROVIDERS and not background and not external:
                raw_run_id = row.get("runId")
                if raw_run_id is None or row.get("reporting") is True or self.is_orchestrated_worker(app_id):
                    external = True
                else:
                    registry_id = _text(raw_run_id)
            if app_id in result:
                raise CloudCLIError("CloudCLI returned a duplicate running app session")
            result[app_id] = _Running(
                provider=provider,
                started_ms=_sequence(row.get("startedAt")),
                last_seq=_sequence(row.get("lastSeq")),
                background_only=background,
                background_active=background or bool(tasks),
                external=external,
                registry_id=registry_id,
            )
        recent = {}
        if self._antigravity_fork and payload.get("recentTerminal") is not None:
            for item in _list(payload.get("recentTerminal")):
                row = _object(item)
                app_id = _text(row.get("sessionId"))
                provider = _text(row.get("provider"))
                if (
                    provider not in _FORK_OBSERVED_PROVIDERS
                    or self.is_orchestrated_worker(app_id)
                    or app_id in result
                    or app_id in recent
                ):
                    continue
                recent[app_id] = _RecentTerminal(
                    provider=provider,
                    started_ms=_sequence(row.get("startedAt")),
                    completed_ms=_sequence(row.get("completedAt")),
                    last_seq=_sequence(row.get("lastSeq")),
                    registry_id=_text(row.get("runId")),
                )
        return result, recent

    def _running(self) -> dict[str, _Running]:
        return self._running_snapshot()[0]

    def check(self) -> dict:
        self._authenticated_user()
        running = self._running()
        if self._agent_headers:
            capabilities = _object(self._get("/api/agent/capabilities", agent=True))
            if capabilities.get("sessionStatus") is not True:
                raise CloudCLIError("CloudCLI Agent does not expose session status")
        return {
            "authenticated": True,
            "running": len(running),
            "agent_status_available": bool(self._agent_headers),
        }

    def _authenticated_user(self) -> int:
        if self._user_id is None:
            response = _object(self._get("/api/auth/user"))
            self._user_id = _sequence(_object(response.get("user")).get("id"))
        return self._user_id

    def session_state(self, app_id: str) -> Session | None:
        """Read current metadata and activity for one exact app session."""
        return self._session(app_id, self._running())

    def is_orchestrated_worker(self, app_id: str) -> bool:
        if app_id in self._orchestrated_sessions:
            return True
        if self._exclude_session is not None and bool(self._exclude_session(app_id)):
            self._orchestrated_sessions.add(app_id)
            return True
        return False

    def find_session_by_provider_id(
        self,
        provider: str,
        provider_id: str,
        project_path: str | None = None,
        *,
        known_app_id: str | None = None,
        canonical_only: bool = False,
    ) -> Session | None:
        """Locate the peer session row for a shared native thread ID without mutating state."""
        if not provider or not provider_id:
            return None
        running = self._running()

        def _matches(session: Session | None) -> Session | None:
            if (
                session is not None
                and session.provider == provider
                and session.provider_id == provider_id
            ):
                self._provider_id_index[(provider, provider_id)] = session.app_id
                return session
            return None

        def _probe_exact(candidate_app_id: str) -> Session | None:
            return _matches(self._session(candidate_app_id, running))

        def _probe_by_native_id() -> Session | None:
            try:
                detail = self._data(f"/api/providers/sessions/{_segment(provider_id)}")
            except CloudCLIError as exc:
                if exc.status == 404:
                    return None
                raise
            canonical_app_id = _text(detail.get("sessionId"))
            tried.add(canonical_app_id)
            match = _probe_exact(canonical_app_id)
            if canonical_only and (not match or match.project_path != project_path):
                raise CloudCLIError("Canonical peer session mismatch")
            return match

        tried: set[str] = set()
        if canonical_only:
            # Both supported servers resolve GET details by app ID or native ID.
            # Never run paginated discovery inside a wake dispatch transaction.
            return _probe_by_native_id()
        known_missed = False
        for first_id in (known_app_id, self._provider_id_index.get((provider, provider_id))):
            if isinstance(first_id, str) and first_id and first_id not in tried:
                tried.add(first_id)
                matched = (
                    _probe_by_native_id()
                    if first_id == provider_id
                    else _probe_exact(first_id)
                )
                if matched is not None:
                    return matched
                if self._provider_id_index.get((provider, provider_id)) == first_id:
                    self._provider_id_index.pop((provider, provider_id), None)
                if first_id == known_app_id:
                    known_missed = True

        if provider_id not in tried:
            tried.add(provider_id)
            matched = _probe_by_native_id()
            if matched is not None:
                return matched

        if known_missed or not self._session_locations or time.monotonic() >= self._next_discovery:
            self._discovery = self._discover()
            self._next_discovery = time.monotonic() + self._discovery_interval

        cached_id = self._provider_id_index.get((provider, provider_id))
        if isinstance(cached_id, str) and cached_id not in tried:
            tried.add(cached_id)
            matched = _probe_exact(cached_id)
            if matched is not None:
                return matched

        for prefer_same_path in (True, False) if project_path is not None else (False,):
            for app_id, (project_id, row_provider) in list(self._session_locations.items()):
                if row_provider != provider or app_id in tried:
                    continue
                same_path = self._project_paths.get(project_id) == project_path
                if project_path is not None and same_path != prefer_same_path:
                    continue
                tried.add(app_id)
                matched = _probe_exact(app_id)
                if matched is not None:
                    return matched

        try:
            archived_payload = self._data("/api/providers/sessions/archived")
            archived_rows = _list(archived_payload.get("sessions", []))
        except CloudCLIError as exc:
            if exc.status == 404:
                archived_rows = []
            else:
                raise
        for prefer_same_path in (True, False) if project_path is not None else (False,):
            for item in archived_rows:
                row = _object(item)
                if row.get("provider") != provider:
                    continue
                same_path = row.get("projectPath") in (None, project_path)
                if project_path is not None and same_path != prefer_same_path:
                    continue
                app_id = _optional_text(row.get("sessionId") or row.get("id"))
                if not app_id or app_id in tried:
                    continue
                tried.add(app_id)
                matched = _probe_exact(app_id)
                if matched is not None:
                    return matched
        return None

    def idle_without_approvals(self, app_id: str) -> bool:
        """Read a fresh subscription ack without replaying conversation history."""
        with self._open_socket() as ws:
            ws.send(json.dumps({"type": "chat.subscribe", "sessions": [
                {"sessionId": app_id, "lastSeq": _MAX_SEQ},
            ]}))
            deadline = time.monotonic() + self._timeout
            for _ in range(_WS_FRAME_LIMIT):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                frame = _object(json.loads(ws.recv(timeout=remaining)))
                if frame.get("sessionId") == app_id and frame.get("kind") == "chat_subscribed":
                    return (frame.get("isProcessing") is False and frame.get("pendingPermissions") == []
                            and (not self._antigravity_fork or (
                                frame.get("backgroundTasks") == []
                                and frame.get("backgroundWorkPending") is False)))
        return False

    def send_resume(self, session: Session, content: str, *, verify_turn=None) -> ResumeReceipt:
        """Send once on a dedicated socket after rechecking the exact session.

        A Codex event on this sender socket confirms receipt. The caller
        verifies the corresponding native turn independently.
        """
        if self._antigravity_fork and session.provider != "codex":
            return ResumeReceipt("not_sent", "antigravity_native_resume_unverified")
        if self._antigravity_fork and self.is_orchestrated_worker(session.app_id):
            return ResumeReceipt("not_sent", "cloudcli_resume_orchestrated_worker")
        if not self._user_token:
            return ResumeReceipt("not_sent", "cloudcli_user_auth_required")
        if (
            session.provider != "codex" or not session.provider_id
            or not session.latest_turn_id or not session.settings_verified
            or not session.model or not session.effort
            or session.running is not False or session.background_active is not False
            or session.archived is not False
            or not isinstance(content, str) or not content.strip()
        ):
            return ResumeReceipt("not_sent", "cloudcli_resume_settings_unverified")

        expected_permissions = _RESUME_PERMISSIONS.get(session.permission_mode)
        effective = session.effective_options or {}
        sandbox = effective.get("sandbox_policy")
        if not isinstance(sandbox, dict) or expected_permissions != (
            sandbox.get("type"), effective.get("approval_policy"),
        ):
            return ResumeReceipt("not_sent", "cloudcli_resume_permission_unverified")
        if "permission_profile" in effective or session.permission_mode == "bypassPermissions":
            profile = effective.get("permission_profile")
            profile_kind = profile.get("kind", profile.get("type")) if isinstance(profile, dict) else None
            if session.permission_mode == "bypassPermissions":
                valid_profile = (
                    sandbox == {"type": "danger-full-access"}
                    and effective.get("approvals_reviewer") == "user"
                    and (
                        (profile == {"type": "disabled"} and effective.get("file_system_sandbox_policy") is None)
                        or (profile_kind == "managed" and isinstance(effective.get("file_system_sandbox_policy"), dict))
                    )
                )
            else:
                valid_profile = (
                    effective.get("approvals_reviewer") == "user"
                    and profile_kind == "managed"
                    and isinstance(effective.get("file_system_sandbox_policy"), dict)
                )
            if not valid_profile:
                return ResumeReceipt("not_sent", "cloudcli_resume_permission_unverified")

        issue = self.resume_catalog_issue(session)
        if issue:
            return issue
        try:
            ws = self._open_socket()
        except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError):
            return ResumeReceipt("not_sent", "cloudcli_resume_preflight_unavailable")

        try:
            return self._send_resume(ws, session, content, verify_turn)
        finally:
            try:
                ws.close()
            except (OSError, WebSocketException):
                pass

    def resume_catalog_issue(self, session: Session) -> ResumeReceipt | None:
        """Use the same server, model and effort checks for previews and native sends."""
        try:
            health = _object(self._get("/health"))
            version = health.get("version")
            version_ok = (
                health.get("status") == "ok" and _fork_codex_version_supported(version)
                if self._antigravity_fork
                else version in self._server_versions
            )
            if not version_ok:
                return ResumeReceipt("not_sent", "cloudcli_resume_version_unverified")
            catalog = self._data("/api/providers/codex/models")
            models = _list(_object(catalog.get("models")).get("OPTIONS"))
            matches = [row for row in map(_object, models) if row.get("value") == session.model]
            if (
                catalog.get("provider") != "codex" or len(matches) != 1
                or matches[0].get("isCustom") is not False
            ):
                return ResumeReceipt("not_sent", "cloudcli_resume_model_unverified")
            efforts = _list(_object(matches[0].get("effort")).get("values"))
            if (
                session.effort == "default"
                or not any(_object(option).get("value") == session.effort for option in efforts)
            ):
                return ResumeReceipt("not_sent", "cloudcli_resume_effort_unverified")
            return None
        except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError):
            return ResumeReceipt("not_sent", "cloudcli_resume_preflight_unavailable")

    def _send_resume(self, ws: ClientConnection, session: Session, content: str, verify_turn) -> ResumeReceipt:
        try:
            current = self._session(session.app_id, {})
            running = self._running()
        except CloudCLIError:
            return ResumeReceipt("not_sent", "cloudcli_resume_recheck_unavailable")
        if session.app_id in running:
            return ResumeReceipt("conflict", "cloudcli_run_in_progress")
        if (
            current is None or current.provider != session.provider
            or current.app_id != session.app_id or current.provider_id != session.provider_id
            or current.project_id != session.project_id or current.project_path != session.project_path
            or current.archived is not False or current.running is not False
            or current.model != session.model or current.effort != session.effort
            or current.permission_mode != session.permission_mode
        ):
            return ResumeReceipt("not_sent", "cloudcli_resume_target_changed")
        if verify_turn is not None and not verify_turn(session):
            return ResumeReceipt("not_sent", "cloudcli_resume_turn_or_scope_changed")

        payload = json.dumps({
            "type": "chat.send",
            "sessionId": session.app_id,
            "content": content,
            "options": {
                "model": session.model,
                "effort": session.effort,
                "permissionMode": session.permission_mode,
            },
        })
        try:
            ws.send(payload)
            wait_budget = max(self._timeout, 10.0) if self._antigravity_fork else self._timeout
            deadline = time.monotonic() + wait_budget
            for _ in range(_WS_FRAME_LIMIT):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                frame = _object(json.loads(ws.recv(timeout=remaining)))
                if frame.get("sessionId") != session.app_id:
                    continue
                kind = _text(frame.get("kind"))
                if kind == "protocol_error":
                    code = frame.get("code")
                    if code == "RUN_IN_PROGRESS":
                        return ResumeReceipt("conflict", "cloudcli_run_in_progress")
                    if code in ("SESSION_NOT_FOUND", "UNSUPPORTED_PROVIDER"):
                        return ResumeReceipt("rejected", "cloudcli_resume_target_rejected")
                    break
                seq = frame.get("seq")
                seq_ok = (
                    type(seq) is int and 1 <= seq < _MAX_SEQ
                    if self._antigravity_fork
                    else type(seq) is int and seq == 1
                )
                if frame.get("provider") == "codex" and seq_ok:
                    return ResumeReceipt("accepted", "cloudcli_resume_receipt_observed")
        except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError, RecursionError):
            pass
        return ResumeReceipt("ambiguous", "cloudcli_resume_receipt_unavailable")

    def _session(self, app_id: str, running: dict[str, _Running]) -> Session | None:
        path = f"/api/providers/sessions/{_segment(app_id)}"
        try:
            detail = self._data(path)
        except CloudCLIError as exc:
            if exc.status == 404:
                return None
            raise
        if detail.get("sessionId") != app_id:
            raise CloudCLIError("CloudCLI resolved a different app session ID")
        provider = _text(detail.get("provider"))
        project = detail.get("project")
        if project is None:
            return None
        project = _object(project)
        project_id = _text(project.get("projectId"))
        project_path = _text(project.get("path"))
        if not project_path.startswith("/") or project.get("fullPath") != project_path:
            raise CloudCLIError("CloudCLI returned an inconsistent project path")
        location = self._session_locations.get(app_id)
        if (location and location != (project_id, provider)
                or project_id in self._project_paths and self._project_paths[project_id] != project_path):
            raise CloudCLIError("CloudCLI session location disagrees with discovery")
        try:
            provider_id = _text(self._data(path + "/provider-id").get("sessionId"))
        except CloudCLIError as exc:
            if exc.status != 409:
                raise
            provider_id = None
        if provider_id is not None:
            self._provider_id_index[(provider, provider_id)] = app_id

        active = running.get(app_id)
        model = effort = permission_mode = None
        # Both official CloudCLI and the custom fork resolve saved session
        # settings (model, effort, permissionMode) from this read-only endpoint.
        if provider == "codex":
            selection = self._data(
                f"/api/providers/{provider}/sessions/{_segment(app_id)}/active-model"
            )
            if selection.get("sessionId") != app_id or selection.get("provider") != provider:
                raise CloudCLIError("CloudCLI returned mismatched session settings")
            if selection.get("source") == "session":
                model = _optional_text(selection.get("model"))
            effort = _optional_text(selection.get("effort"))
            permission_mode = _optional_text(selection.get("permissionMode"))
        if active and active.provider != provider:
            raise CloudCLIError("CloudCLI returned conflicting session providers")

        processing = active is not None and not active.background_only
        if self._agent_headers:
            agent = _object(self._get(f"/api/agent/sessions/{_segment(app_id)}", agent=True))
            if (
                agent.get("sessionId") != app_id
                or agent.get("provider") != provider
                or "providerSessionId" not in agent
                or agent["providerSessionId"] != provider_id
            ):
                raise CloudCLIError("CloudCLI returned conflicting Agent session mapping")
            agent_processing = _bool(agent.get("processing"))
            if not (active and active.external):
                # Two independently timed reads may legitimately see a transition.
                processing = processing if processing == agent_processing else None

        summary = detail.get("summary")
        if not isinstance(summary, str):
            raise CloudCLIError("CloudCLI returned an invalid session summary")
        archived = _bool(detail.get("isArchived"))
        project_archived = _bool(project.get("isArchived"))
        return Session(
            app_id=app_id,
            provider=provider,
            project_id=project_id,
            project_name=project_id if self._antigravity_fork else _text(project.get("displayName")),
            project_path=project_path,
            title=app_id if self._antigravity_fork else " ".join(summary.split())[:200],
            provider_id=provider_id,
            model=model,
            effort=effort,
            permission_mode=permission_mode,
            running=processing,
            archived=archived or project_archived,
            background_active=active.background_active if active else False,
        )

    def close(self) -> None:
        ws, self._ws = self._ws, None
        self._subscriptions.clear()
        self._attached_sessions.clear()
        if ws is not None:
            ws.close()

    def _open_socket(self) -> ClientConnection:
        return connect(
            self._ws_url,
            additional_headers=self._user_headers,
            open_timeout=self._timeout,
            close_timeout=0.5,
            proxy=None,
            max_size=_MAX_HTTP_BYTES,
            logger=_WS_LOG,
        )

    def _connect(self) -> bool:
        if self._ws is not None:
            return True
        if time.monotonic() < self._next_connect:
            return False
        try:
            self._ws = self._open_socket()
        except InvalidStatus as exc:
            status = exc.response.status_code
            if status in {401, 403}:
                raise CloudCLIError("CloudCLI websocket authorization failed", status) from None
            self._next_connect = time.monotonic() + 1
        except (OSError, WebSocketException, ValueError):
            self._next_connect = time.monotonic() + 1
        return self._ws is not None

    @staticmethod
    def _read_cursors(cursors: dict) -> tuple[int | None, dict[str, _Cursor], dict[str, int]]:
        if not cursors:
            return None, {}, {}
        if type(cursors.get("version")) is not int or cursors["version"] != 1:
            raise CloudCLIError("Unsupported CloudCLI cursor version")
        baseline = _sequence(cursors.get("baseline_ms"))
        source = _object(cursors.get("runs"))
        raw_terminal = _object(cursors.get("terminal_runs", {}))
        terminal_runs = {_text(run_id): _sequence(stamp) for run_id, stamp in raw_terminal.items()}
        return baseline, {
            _text(key): _Cursor(
                provider=_text(_object(value).get("provider")),
                started_ms=_sequence(value.get("started_ms")),
                last_seq=_sequence(value["last_seq"]) if value.get("last_seq") is not None else None,
                coverage=_bool(value.get("coverage")),
                terminal=_bool(value.get("terminal")),
                registry_id=_optional_text(value.get("registry_id")),
                stream_epoch=_optional_text(value.get("stream_epoch")),
                completed_replay=_bool(value.get("completed_replay", False)),
                expected_last_seq=_sequence(value.get("expected_last_seq", 0)),
                replay_deadline_ms=(
                    _sequence(value["replay_deadline_ms"])
                    if value.get("replay_deadline_ms") is not None
                    else None
                ),
            )
            for key, value in source.items()
        }, terminal_runs

    def _event(
        self,
        poll: _Poll,
        app_id: str,
        kind: str,
        cursor: _Cursor,
        *,
        error_code: str | None = None,
        native_step: int | None = None,
        observed_at: float | None = None,
        codex_turn_complete: bool = False,
    ) -> None:
        cached_session = poll.sessions.get(app_id)
        if (
            app_id not in poll.sessions
            or (
                kind in {"failed", "completed", "cancelled", "observed"}
                and cached_session is not None
                and cached_session.provider_id is None
            )
        ):
            poll.sessions[app_id] = self._session(app_id, poll.running)
        session = poll.sessions[app_id]
        if session is None or session.provider != cursor.provider:
            poll.unresolved_events += 1
            return
        poll.events.append(
            RunEvent(
                session=session,
                kind=kind,
                observed_at=time.time() if observed_at is None else observed_at,
                run_id=cursor.run_id,
                coverage_complete=cursor.coverage,
                error_code=error_code,
                native_step=native_step,
                started_at=cursor.started_ms / 1000.0,
                codex_turn_complete=codex_turn_complete,
            )
        )

    def _gap(self, poll: _Poll, app_id: str, *, codex_turn_complete: bool = False) -> None:
        cursor = poll.cursors[app_id]
        cursor.coverage = False
        gap_key = (app_id, cursor.run_id)
        if gap_key not in poll.gaps:
            poll.gaps.add(gap_key)
            self._event(poll, app_id, "observed", cursor, codex_turn_complete=codex_turn_complete)

    def _subscribe(self, poll: _Poll) -> None:
        if self._ws is None:
            return
        if any(
            app_id not in self._subscriptions
            and not cursor.terminal
            and app_id in self._attached_sessions
            for app_id, cursor in poll.cursors.items()
        ):
            self.close()
            if not self._connect():
                return
        targets = []
        for app_id, cursor in poll.cursors.items():
            if app_id in self._subscriptions or cursor.terminal:
                continue
            if self._antigravity_fork and cursor.completed_replay and cursor.registry_id:
                if cursor.stream_epoch is not None and cursor.last_seq is not None and cursor.last_seq > 0:
                    requested_replay = cursor.last_seq
                    current_scope = False
                    sub_target = {
                        "sessionId": app_id,
                        "lastSeq": requested_replay,
                        "streamEpoch": cursor.stream_epoch,
                        "expectedRunId": cursor.registry_id,
                    }
                else:
                    requested_replay = 0
                    current_scope = True
                    sub_target = {
                        "sessionId": app_id,
                        "lastSeq": 0,
                        "replayScope": "current_run",
                        "expectedRunId": cursor.registry_id,
                    }
                self._subscriptions[app_id] = _Subscription(
                    requested_replay,
                    cursor.expected_last_seq,
                    time.monotonic() + self._timeout,
                    allow_completed=True,
                    current_run_scope=current_scope,
                )
                targets.append(sub_target)
                continue
            active = poll.running.get(app_id)
            if (
                not active
                or active.started_ms != cursor.started_ms
                or active.background_only
                or active.external
            ):
                continue
            # A first observation of an existing run attaches at the head
            # without replaying events that preceded this observer's baseline.
            requested = cursor.last_seq if cursor.last_seq is not None else _MAX_SEQ
            current_scope = False
            target = {"sessionId": app_id, "lastSeq": requested}
            if self._antigravity_fork:
                if (cursor.stream_epoch is None or cursor.last_seq in (None, 0)) and cursor.coverage:
                    requested = 0
                    current_scope = True
                    target.update(lastSeq=0, replayScope="current_run")
                elif cursor.stream_epoch is None:
                    target["lastSeq"] = active.last_seq
                else:
                    target["streamEpoch"] = cursor.stream_epoch
            self._subscriptions[app_id] = _Subscription(
                requested,
                active.last_seq,
                time.monotonic() + self._timeout,
                current_run_scope=current_scope,
            )
            targets.append(target)
        if targets:
            try:
                self._ws.send(json.dumps({"type": "chat.subscribe", "sessions": targets}))
                for item in targets:
                    self._attached_sessions.add(item["sessionId"])
            except (OSError, WebSocketException):
                self.close()

    def _frame(self, poll: _Poll, frame: dict) -> None:
        kind = frame.get("kind")
        app_id = frame.get("sessionId")
        if not isinstance(app_id, str) or app_id not in self._subscriptions:
            return
        sub = self._subscriptions[app_id]
        cursor = poll.cursors[app_id]
        if kind == "chat_subscribed":
            try:
                seq = _sequence(frame.get("lastSeq"))
                processing = _bool(frame.get("isProcessing"))
                pending = _list(frame.get("pendingPermissions"))
            except CloudCLIError:
                self._gap(poll, app_id)
                self._subscriptions.pop(app_id)
                return
            if self._antigravity_fork:
                epoch = _optional_text(frame.get("streamEpoch"))
                if (not epoch or frame.get("activeRunId") != cursor.registry_id
                        or (cursor.stream_epoch is not None and cursor.stream_epoch != epoch)):
                    self._gap(poll, app_id)
                    self._subscriptions.pop(app_id)
                    return
                if sub.current_run_scope:
                    base = frame.get("replayAfterSeq")
                    if (
                        type(base) is not int
                        or not 0 <= base <= seq
                        or (cursor.last_seq not in (None, 0) and base != cursor.last_seq)
                    ):
                        self._gap(poll, app_id)
                        self._subscriptions.pop(app_id)
                        return
                    cursor.last_seq = base
                if (
                    frame.get("stale") is not False
                    or (sub.current_run_scope and frame.get("replayCompleteForCurrentRun") is not True)
                    or frame.get("backgroundWorkPending") is not False
                    or frame.get("backgroundTasks") != []
                ):
                    self._gap(poll, app_id)
                cursor.stream_epoch = epoch
            if (
                sub.replay_through is not None
                or (not processing and not sub.allow_completed)
                or seq < sub.expected_seq
                or (cursor.last_seq is not None and seq < cursor.last_seq)
            ):
                self._gap(poll, app_id)
                self._subscriptions.pop(app_id)
                return
            sub.replay_through = seq
            sub.deadline = time.monotonic() + self._timeout
            if sub.requested_seq == _MAX_SEQ:
                cursor.last_seq = seq
            if sub.allow_completed and cursor.last_seq is not None and cursor.last_seq >= seq and not cursor.terminal:
                self._gap(poll, app_id)
                self._subscriptions.pop(app_id, None)
                return
            if pending:
                self._event(poll, app_id, "approval", cursor)
            return
        if "seq" not in frame or cursor.terminal:
            return
        if sub.replay_through is None:
            self._gap(poll, app_id)
            return
        if self._antigravity_fork and frame.get("streamEpoch") != cursor.stream_epoch:
            self._gap(poll, app_id)
            return

        try:
            seq = _sequence(frame["seq"])
        except CloudCLIError:
            self._gap(poll, app_id)
            return
        previous = cursor.last_seq
        if previous is not None and seq <= previous:
            return
        if previous is None or seq != previous + 1:
            self._gap(poll, app_id)
        cursor.last_seq = seq
        sub.deadline = time.monotonic() + self._timeout
        if frame.get("provider") != cursor.provider:
            self._gap(poll, app_id)
            return
        if kind == "complete":
            if frame.get("actualSessionId") != app_id:
                self._gap(poll, app_id)
                return
            aborted = frame.get("aborted")
            success = frame.get("success")
            exit_code = frame.get("exitCode")
            if (
                type(aborted) is not bool
                or type(success) is not bool
                or type(exit_code) is not int
                or success != (not aborted and exit_code == 0)
            ):
                # Official 1.37.15 forwards Codex turn.completed before the
                # process result and suppresses the latter as a duplicate.
                # Keep the gap for quota recovery. Only an otherwise intact
                # stream can supply this hint for a separate native check.
                compact = (not self._antigravity_fork and cursor.provider == "codex"
                           and cursor.coverage and not {"aborted", "success", "exitCode"}.intersection(frame))
                self._gap(poll, app_id, codex_turn_complete=compact)
                return
            cursor.terminal = True
            if sub.allow_completed:
                self._subscriptions.pop(app_id, None)
            outcome = "cancelled" if aborted else "completed" if success else "failed"
            raw_code = frame.get("terminalCode")
            raw_step = frame.get("terminalNativeStep")
            native_step = raw_step if type(raw_step) is int and 0 <= raw_step < _MAX_SEQ else None
            terminal_code = (
                raw_code
                if (
                    self._antigravity_fork
                    and outcome == "failed"
                    and cursor.coverage
                    and raw_code in {
                        "antigravity_model_quota_exhausted",
                        "antigravity_credits_exhausted",
                    }
                    and ("terminalNativeStep" not in frame or native_step is not None)
                )
                else None
            )
            self._event(
                poll,
                app_id,
                outcome,
                cursor,
                error_code=terminal_code,
                native_step=native_step if terminal_code is not None else None,
            )
        elif kind in {"error", "permission_request"}:
            observation = "approval" if kind == "permission_request" else "observed"
            self._event(poll, app_id, observation, cursor)
        if (
            sub.allow_completed
            and not cursor.terminal
            and sub.replay_through is not None
            and cursor.last_seq >= sub.replay_through
        ):
            self._gap(poll, app_id)
            self._subscriptions.pop(app_id, None)

    def _drain(self, poll: _Poll, wait: float) -> None:
        ws = self._ws
        if ws is None:
            return
        start = time.monotonic()
        until = start + wait
        burst_ceiling = start + wait + (0.10 if wait > 0 else 0.0)
        frame_budget = (
            max(_WS_FRAME_LIMIT, _WS_REPLAY_FRAME_LIMIT * max(1, len(self._subscriptions)))
            if self._subscriptions
            else _WS_FRAME_LIMIT
        )
        saw_frame = False
        for _ in range(frame_budget):
            now_mono = time.monotonic()
            remaining = until - now_mono
            if remaining <= 0 and saw_frame and now_mono < burst_ceiling and self._subscriptions:
                remaining = min(0.005, burst_ceiling - now_mono)
            try:
                raw = ws.recv(timeout=max(0.0, remaining))
            except TimeoutError:
                break
            except (OSError, WebSocketException):
                self.close()
                break
            saw_frame = True
            try:
                frame = _object(json.loads(raw))
                if _text(frame.get("kind")) == "protocol_error":
                    raise CloudCLIError("CloudCLI rejected the websocket observation")
            except (CloudCLIError, ValueError, RecursionError):
                # An unreadable frame could contain a sequence or terminal marker.
                for app_id in self._subscriptions:
                    self._gap(poll, app_id)
                self.close()
                break
            self._frame(poll, frame)
        now = time.monotonic()
        for app_id, sub in self._subscriptions.items():
            cursor = poll.cursors[app_id]
            incomplete = (
                not cursor.terminal
                if sub.allow_completed
                else (
                    sub.replay_through is None
                    or cursor.last_seq is None
                    or cursor.last_seq < sub.replay_through
                )
            )
            if sub.deadline <= now and incomplete:
                self._gap(poll, app_id)
                self.close()
                break

    def poll(self, cursors: dict) -> ObservationBatch:
        try:
            return self._poll(cursors)
        except CloudCLIError:
            # The caller retains the previous durable cursor when a poll fails.
            # Discard in-memory subscriptions so the next poll can request replay.
            self.close()
            raise

    def _poll(self, cursors: dict) -> ObservationBatch:
        user_id = self._authenticated_user()
        if cursors and (cursors.get("origin"), cursors.get("user_id")) != (self._base_url, user_id):
            raise CloudCLIError("CloudCLI cursor belongs to another origin or user")
        baseline, known, terminal_runs = self._read_cursors(cursors)
        initial_poll = baseline is None
        if time.monotonic() >= self._next_discovery:
            self._discovery = self._discover()
            self._next_discovery = time.monotonic() + self._discovery_interval
        boundary = int(time.time() * 1000)
        current, recent_terminal = self._running_snapshot()
        baseline = boundary if baseline is None else baseline
        poll = _Poll(current, known)

        replay_window_ms = max(10_000, min(_WS_REPLAY_RETENTION_MS, int(self._timeout * 6 * 1000)))
        if self._subscriptions.keys() - known.keys():
            self.close()
        for app_id, cursor in known.items():
            run = current.get(app_id)
            recent = recent_terminal.get(app_id)
            replaced_active = (
                self._antigravity_fork
                and run is not None
                and run.registry_id is not None
                and run.registry_id != cursor.registry_id
            )
            replaced_recent = (
                self._antigravity_fork
                and run is None
                and recent is not None
                and recent.registry_id != cursor.registry_id
            )
            if replaced_active or replaced_recent:
                # Fork frames carry the session epoch, not a run ID. Reset an
                # active subscription when the slot moves to a newer run so
                # queued frames from the older run cannot pollute the successor.
                if app_id in self._subscriptions:
                    self.close()
                continue
            if (
                run is not None
                and run.provider == cursor.provider
                and run.started_ms == cursor.started_ms
                and run.registry_id == cursor.registry_id
                and cursor.last_seq is not None
                and run.last_seq < cursor.last_seq
                and not cursor.terminal
            ):
                # Compare with the persisted cursor before draining frames that
                # may have arrived after the HTTP snapshot was taken.
                self._gap(poll, app_id)
                cursor.last_seq = None
                self.close()
        # Drain the old subscriptions before reconciling REST so a terminal
        # already delivered to our socket can explain an otherwise vanished run.
        self._drain(poll, 0)
        for app_id, cursor in list(known.items()):
            run = current.get(app_id)
            recent = recent_terminal.get(app_id)
            replay_expired = (
                cursor.replay_deadline_ms is not None
                and boundary >= cursor.replay_deadline_ms
            )
            if (
                run is None
                and recent is not None
                and recent.provider == cursor.provider
                and recent.started_ms == cursor.started_ms
                and recent.registry_id == cursor.registry_id
                and cursor.coverage
                and not cursor.terminal
                and not replay_expired
            ):
                if not cursor.completed_replay:
                    if app_id in self._subscriptions:
                        self.close()
                    cursor.completed_replay = True
                    cursor.replay_deadline_ms = boundary + replay_window_ms
                    if cursor.stream_epoch is None or cursor.last_seq is None or cursor.last_seq <= 0:
                        cursor.stream_epoch = None
                        cursor.last_seq = 0
                    cursor.expected_last_seq = recent.last_seq
                else:
                    if cursor.replay_deadline_ms is None:
                        cursor.replay_deadline_ms = boundary + replay_window_ms
                    cursor.expected_last_seq = max(cursor.expected_last_seq, recent.last_seq)
                continue
            if (
                run is None
                or run.provider != cursor.provider
                or run.background_only
                or run.external
                or run.started_ms != cursor.started_ms
                or run.registry_id != cursor.registry_id
            ):
                if not cursor.terminal:
                    self._gap(poll, app_id)
                if cursor.registry_id:
                    terminal_runs[cursor.registry_id] = boundary
                if app_id in self._subscriptions:
                    self.close()
                known.pop(app_id)
                self._subscriptions.pop(app_id, None)

        for app_id, run in current.items():
            if run.provider not in self._observed_providers or run.background_only or run.external:
                continue
            if app_id not in known:
                starts_after_baseline = not initial_poll and run.started_ms > baseline
                cursor = _Cursor(
                    provider=run.provider,
                    started_ms=run.started_ms,
                    last_seq=0 if starts_after_baseline else None,
                    coverage=starts_after_baseline,
                    registry_id=run.registry_id,
                )
                known[app_id] = cursor
                if cursor.coverage:
                    self._event(poll, app_id, "started", cursor)

        for app_id, recent in recent_terminal.items():
            if recent.registry_id in terminal_runs:
                terminal_runs[recent.registry_id] = boundary
                continue
            if (
                recent.provider not in self._observed_providers
                or initial_poll
                or recent.started_ms <= baseline
                or app_id in known
                or app_id in current
                or not self._connect()
            ):
                continue
            cursor = _Cursor(
                provider=recent.provider,
                started_ms=recent.started_ms,
                last_seq=0,
                coverage=True,
                registry_id=recent.registry_id,
                completed_replay=True,
                expected_last_seq=recent.last_seq,
                replay_deadline_ms=boundary + replay_window_ms,
            )
            known[app_id] = cursor
            self._event(
                poll,
                app_id,
                "started",
                cursor,
                observed_at=min(time.time(), recent.completed_ms / 1000.0),
            )

        if known and self._connect():
            self._subscribe(poll)
            self._drain(poll, _WS_WINDOW)
        for app_id, cursor in list(known.items()):
            if not cursor.completed_replay:
                continue
            expired = (
                cursor.replay_deadline_ms is not None
                and boundary >= cursor.replay_deadline_ms
            )
            if cursor.terminal or not cursor.coverage or expired:
                was_subscribed = app_id in self._subscriptions
                if not cursor.terminal:
                    self._gap(poll, app_id)
                if cursor.registry_id:
                    terminal_runs[cursor.registry_id] = boundary
                known.pop(app_id, None)
                self._subscriptions.pop(app_id, None)
                if not cursor.terminal and was_subscribed:
                    self.close()
        cutoff_ms = max(0, boundary - 600_000)
        pruned_terminal = dict(
            sorted(
                ((rid, stamp) for rid, stamp in terminal_runs.items() if stamp >= cutoff_ms),
                key=lambda item: item[1],
            )[-256:]
        )
        next_cursors = {
            "version": 1,
            "origin": self._base_url,
            "user_id": user_id,
            "baseline_ms": baseline,
            "runs": {app_id: cursor.serialize() for app_id, cursor in known.items()},
        }
        if pruned_terminal:
            next_cursors["terminal_runs"] = pruned_terminal
        return ObservationBatch(
            cursors=next_cursors,
            events=poll.events,
            discovery={
                **self._discovery,
                "connection": "websocket_unavailable" if known and self._ws is None else "connected",
                "running": len(current),
                "running_by_provider": dict(Counter(run.provider for run in current.values())),
                "background": sum(run.background_active for run in current.values()),
                "websocket_connected": self._ws is not None,
                "coverage_gaps": len(poll.gaps),
                "unresolved_events": poll.unresolved_events,
            },
        )
