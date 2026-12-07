"""Evidence available from the deployed Antigravity fork and official agy."""

from contextlib import closing
from dataclasses import replace
from datetime import datetime
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import time
from urllib.parse import unquote, urlsplit
from uuid import UUID

from .base import Capability, Decision, Interruption, QuotaSnapshot, QuotaWindow
from .binding import _args, _boot, _file_version, _process
from ..cloudcli import CloudCLIError, _segment

FORK_URL = "http://127.0.0.1:3102"
FORK_VERSION = "2.29.1"
EVIDENCE_GAPS = (
    "antigravity_terminal_reason_unverified",
    "antigravity_google_account_and_meter_unverified",
    "antigravity_effective_settings_unverified",
    "antigravity_request_and_native_turn_unverified",
)
_VERSION = re.compile(r"[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}")
_BUCKET = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}")
_MODEL_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")
_NATIVE_TAIL_BYTES = 512 * 1024
_DURATIONS = {"5h": 300, "weekly": 10080}
_PROVIDER_MODULE = Path("modules/providers/list/antigravity")
_FORK_MODULES = (
    Path("index.js"),
    Path("modules/providers/provider.routes.js"),
    Path("modules/websocket/services/chat-websocket.service.js"),
    *(_PROVIDER_MODULE / f"antigravity-{name}.js"
      for name in ("acp-session-manager", "runtime.provider", "engine-path", "quota.provider")),
)


def _object_file(path):
    with path.open("rb") as stream:
        result = json.loads(stream.read(65537))
    if not isinstance(result, dict):
        raise ValueError("expected object")
    return result


def _directory_id(path):
    info = path.stat()
    if path.resolve(strict=True) != path or not path.is_dir() or info.st_uid != os.getuid():
        raise ValueError("unexpected directory")
    return [str(path), info.st_dev, info.st_ino]


class ForkRuntime:
    def __init__(self, home=None):
        self.home = home or Path.home()
        self.root = self.home / "services/cloudcli-antigravity"
        self.native_root = self.home / ".gemini/antigravity-cli"
        self.agy = self.home / ".local/bin/agy"
        self._agy_generation = None
        self._agy_version = None

    def inspect(self, public_client):
        """Compare the marker, installation and actual process independently."""
        app, state = self.root / "app", self.root / "state"
        entry = app / "dist-server/server/index.js"
        try:
            marker = _object_file(state / "local-server.json")
            pid = marker.get("pid")
            if (type(pid) is not int or pid <= 1 or marker.get("host") != "127.0.0.1"
                    or marker.get("port") != 3102 or marker.get("appRoot") != str(app)
                    or marker.get("installMode") != "npm"):
                return {"status": "instance_marker_unverified"}
            identity = [_directory_id(path) for path in (self.root, state, self.native_root)]
            database = state / "auth.db"
            if database.resolve(strict=True) != database or not database.is_file():
                return {"status": "instance_database_unverified"}
            info = database.stat()
            identity.append([str(database), info.st_dev, info.st_ino])
            manifest = _object_file(app / "package.json")
            version = manifest.get("version")
            if (manifest.get("name") != "cloudcli" or not isinstance(version, str)
                    or not _VERSION.fullmatch(version)):
                return {"status": "fork_installation_unverified"}
            agy = self.agy.resolve(strict=True)
            if not agy.is_file() or agy.stat().st_uid != os.getuid():
                return {"status": "agy_installation_unverified", "fork_version": version}
            identity.append(str(agy))
            generation = _file_version(agy)
            if generation != self._agy_generation:
                result = subprocess.run([str(agy), "--version"], check=True, timeout=5,
                                        stdin=subprocess.DEVNULL, capture_output=True, text=True)
                agy_version = result.stdout.strip()
                if not _VERSION.fullmatch(agy_version):
                    return {"status": "agy_version_unverified", "fork_version": version}
                self._agy_generation, self._agy_version = generation, agy_version
            details = {"fork_version": version, "agy_version": self._agy_version}
            health = public_client._get("/health")
            if not isinstance(health, dict) or health.get("version") != version or health.get("status") != "ok":
                return {**details, "status": "fork_health_mismatch"}
            fork_generation = [_file_version(app / "package.json"),
                               *(_file_version(entry.parent / name) for name in _FORK_MODULES)]
            if version != FORK_VERSION or tuple(map(int, self._agy_version.split("."))) < (1, 5, 22):
                return {**details, "status": "fork_or_agy_contract_unverified"}
        except (CloudCLIError, OSError, ValueError, subprocess.SubprocessError):
            return {"status": "fork_layout_unavailable"}
        proc = Path("/proc") / str(pid)
        try:
            process = [_boot(), pid, _process(pid)[1]]
            if (proc.stat().st_uid != os.getuid() or (proc / "exe").resolve(strict=True).name != "node"
                    or not (proc / "ns/net").samefile("/proc/self/ns/net")):
                return {**details, "status": "fork_process_unverified"}
            args = _args(pid)
            if str(entry) not in args and args[0] != f"node {entry}":
                return {**details, "status": "fork_launch_unverified"}
            expected = {
                "HOME": str(self.home), "HOST": "127.0.0.1", "PORT": "3102", "SERVER_PORT": "3102",
                "CLOUDCLI_STATE_DIR": str(state), "DATABASE_PATH": str(database),
                "CLOUDCLI_ANTIGRAVITY_PATH": str(self.agy), "CLOUDCLI_ANTIGRAVITY_ACP": "1",
                "CLOUDCLI_ANTIGRAVITY_REQUIRE_SANDBOX": "1",
            }
            overrides = {"CLOUDCLI_ANTIGRAVITY_DATA_DIR", "CLOUDCLI_AGY_PATH", "NODE_OPTIONS", "NODE_PATH"}
            runtime = {}
            for item in (proc / "environ").read_bytes().decode(errors="surrogateescape").split("\0"):
                key, _, value = item.partition("=")
                if key in expected or key in overrides:
                    runtime[key] = value
            if (any(runtime.get(key) != value for key, value in expected.items())
                    or any(runtime.get(key) for key in overrides)):
                return {**details, "status": "fork_runtime_configuration_changed"}
            sockets = set()
            for fd in (proc / "fd").iterdir():
                try:
                    target = os.readlink(fd)
                except FileNotFoundError:
                    continue
                if target.startswith("socket:["):
                    sockets.add(target[8:-1])
            with (proc / "net/tcp").open() as stream:
                next(stream)
                owns_listener = any(
                    fields[1] == "0100007F:0C1E" and fields[3] == "0A" and fields[9] in sockets
                    for fields in map(str.split, stream)
                )
            if not owns_listener:
                return {**details, "status": "fork_listener_unverified"}
        except (OSError, ValueError):
            return {**details, "status": "fork_process_unavailable"}
        return {**details, "status": "verified", "identity": identity, "process": process,
                "fork_generation": fork_generation, "agy_generation": generation}


def _workspace_matches(value, path):
    try:
        value = json.loads(value)
    except ValueError:
        pass
    if isinstance(value, list) and value:
        value = value[0]
    if not isinstance(value, str):
        return False
    uri = urlsplit(value)
    if uri.scheme == "file" and not (uri.netloc or uri.query or uri.fragment):
        value = unquote(uri.path)
    return value == path


def inspect_native(root, session):
    """Read the exact summary row. A user step alone cannot attest a failed round."""
    db = root / "conversation_summaries.db"
    try:
        if session.provider != "antigravity" or str(UUID(session.provider_id)) != session.provider_id:
            return {"mapping": "native_session_id_unverified"}
        db = db.resolve(strict=True)
        if db.parent != root or not db.is_file():
            return {"mapping": "native_data_unavailable"}
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=0.5)) as connection:
            rows = connection.execute(
                "SELECT workspace_uris, last_user_input_step_index, not_fully_idle, killed, app_data_dir "
                "FROM conversation_summaries WHERE conversation_id=? LIMIT 2",
                (session.provider_id,),
            ).fetchall()
        if len(rows) != 1 or not _workspace_matches(rows[0][0], session.project_path):
            return {"mapping": "native_workspace_or_session_unverified"}
        _, step, active, killed, app_data_dir = rows[0]
        if app_data_dir != root.name:
            return {"mapping": "native_data_directory_unverified"}
        return {"mapping": "matched", "native_user_step": step if type(step) is int and step >= 0 else None,
                "native_active": {0: False, 1: True}.get(active), "native_killed": killed == 1}
    except (AttributeError, TypeError, OSError, ValueError, sqlite3.Error):
        return {"mapping": "native_data_unavailable"}


def _native_model(root, provider_id, user_step):
    """Report one native model from a bounded transcript tail for the same user step."""
    path = root / "brain" / provider_id / ".system_generated/logs/transcript.jsonl"
    try:
        if path.resolve(strict=True) != path or not path.is_file():
            return None
        with path.open("rb") as stream:
            start = max(0, os.fstat(stream.fileno()).st_size - _NATIVE_TAIL_BYTES)
            stream.seek(start)
            tail = stream.read(_NATIVE_TAIL_BYTES)
        if start:
            tail = tail.partition(b"\n")[2]
        last_input = None
        models = set()
        for line in tail.splitlines():
            row = json.loads(line)
            kind = row.get("type")
            step = row.get("step_index")
            if kind == "USER_INPUT":
                last_input = step if type(step) is int and step >= 0 else None
                models.clear()
            elif kind == "PLANNER_RESPONSE" and last_input == user_step:
                model = row.get("model")
                if type(step) is not int or step <= user_step or not isinstance(model, str):
                    return None
                if not _MODEL_ID.fullmatch(model):
                    return None
                models.add(model)
        if last_input == user_step and len(models) == 1:
            return models.pop()
    except (AttributeError, OSError, ValueError, RecursionError):
        pass
    return None


def _timestamp(value):
    if not isinstance(value, str):
        raise ValueError
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError
    return parsed.timestamp()


class AntigravityAdapter:
    def __init__(self, client, clock=time.time):
        self.client, self.clock = client, clock

    def capabilities(self):
        return Capability("antigravity", "observe", quota_read=True, notes=EVIDENCE_GAPS)

    def inspect_auth(self):
        """Expose credential status separately from CloudCLI JWT and quota binding."""
        unknown = {"authenticated": None, "account_identity_reported": False}
        try:
            result = self.client._data("/api/providers/antigravity/auth/status")
        except CloudCLIError:
            return {**unknown, "reason": "agy_auth_status_unavailable"}
        authenticated = result.get("authenticated")
        if result.get("provider") != "antigravity" or type(authenticated) is not bool:
            return {**unknown, "reason": "agy_auth_status_unverified"}
        email = result.get("email")
        return {"authenticated": authenticated,
                "account_identity_reported": authenticated and isinstance(email, str) and bool(email.strip())}

    def read_quota(self, scope=None):
        # The installed route calls the documented CLI usage operation in the
        # fork's login context. Its output lacks an authenticated account/meter.
        path = "/api/providers/quota?provider=antigravity&refresh=true"
        now = self.clock()
        unavailable = QuotaSnapshot("antigravity", None, now, "unknown", source="cloudcli_agy_usage",
                                    reason="antigravity_quota_unavailable")
        try:
            envelope = self.client._get(path, timeout=35)
        except CloudCLIError as error:
            if error.status in {401, 403}:
                return replace(unavailable, status="auth_required", reason="antigravity_cloudcli_auth_required")
            return unavailable
        try:
            data = envelope["data"]
            if envelope["success"] is not True or data["partitioning"] != "model-family":
                return unavailable
            observed_at = _timestamp(data["updatedAt"])
            if not now - 120 <= observed_at <= self.clock() + 1:
                return replace(unavailable, reason="antigravity_quota_snapshot_stale")
            groups = data["groups"]
            if not isinstance(groups, list) or not 1 <= len(groups) <= 32:
                return unavailable
            windows = []
            ids = set()
            for group in groups:
                buckets = group["buckets"]
                if len(buckets) != 2 or {bucket["window"] for bucket in buckets} != _DURATIONS.keys():
                    return replace(unavailable, reason="antigravity_quota_windows_unverified")
                for bucket in buckets:
                    identifier, kind, fraction = bucket["id"], bucket["window"], bucket["remainingFraction"]
                    if (not _BUCKET.fullmatch(identifier) or identifier in ids
                            or type(fraction) not in (int, float) or not math.isfinite(fraction)
                            or not 0 <= fraction <= 1):
                        return unavailable
                    ids.add(identifier)
                    reset = _timestamp(bucket["resetTime"])
                    windows.append(QuotaWindow(identifier, kind, kind, _DURATIONS[kind],
                                               used_percent=round((1 - fraction) * 100, 6),
                                               resets_at=reset if reset > 0 else None))
        except (KeyError, TypeError, ValueError, OverflowError):
            return unavailable
        return replace(unavailable, observed_at=observed_at, status="observed", windows=tuple(windows),
                       reason="antigravity_google_account_and_meter_unverified")

    def classify_terminal(self, event):
        if event.kind in {"failed", "observed"}:
            return Interruption(EVIDENCE_GAPS[0], source="cloudcli_observation", resumable=False)
        return None

    def validate_resume(self, session):
        return Decision("attention", EVIDENCE_GAPS[2])

    def decide_readiness(self, interruption, snapshot, session, now):
        return Decision("attention", EVIDENCE_GAPS[1])


def inspect_session(client, runtime, app_id):
    session = client.session_state(app_id)
    if session is None or session.provider != "antigravity":
        return {"mapping": "antigravity_app_session_unverified"}
    result = {
        "app_id": session.app_id, "provider_id": session.provider_id, "project_path": session.project_path,
        "running": session.running, "background": session.background_active, "archived": session.archived,
        **inspect_native(runtime.native_root, session),
    }
    if result["mapping"] != "matched":
        return result
    try:
        selection = client._data(f"/api/providers/antigravity/sessions/{_segment(app_id)}/active-model")
    except CloudCLIError:
        selection = {}
    if (selection.get("sessionId"), selection.get("provider"), selection.get("source")) == (
        app_id, "antigravity", "session",
    ):
        options = {name: selection.get(name) for name in ("model", "effort", "permissionMode")}
        if all(isinstance(value, str) and _MODEL_ID.fullmatch(value) for value in options.values()):
            result["stored_options"] = options
    step = result["native_user_step"]
    if step is not None and result["native_active"] is False:
        result["native_model"] = _native_model(runtime.native_root, session.provider_id, step)
    return result
