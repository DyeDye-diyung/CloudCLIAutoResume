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

from websockets.exceptions import WebSocketException

from .base import Capability, Decision, Interruption, MeterScope, QuotaSnapshot, QuotaWindow
from .binding import _args, _boot, _file_version, _process
from ..cloudcli import CloudCLIError, ResumeReceipt, _segment

FORK_URL = "http://127.0.0.1:3102"
FORK_VERSION = "2.29.1"
STRICT_RESUME_CAPABILITY = "antigravityStrictResume"
EVIDENCE_GAPS = (
    "antigravity_terminal_reason_unverified",
    "antigravity_meter_unverified",
    "antigravity_effective_settings_unverified",
    "antigravity_request_and_native_turn_unverified",
)
_VERSION = re.compile(r"[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}")
_BUCKET = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}")
_MODEL_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")
_NATIVE_TAIL_BYTES = 512 * 1024
_DURATIONS = {"5h": 300, "weekly": 10080}
_METER_PREFIXES = {"gemini": ("gemini-",), "3p": ("claude-", "gpt-")}
_METER_BUCKETS = {f"{meter}-{kind}": kind for meter in _METER_PREFIXES for kind in _DURATIONS}
_PERMISSION_MODES = {"default", "acceptEdits", "plan"}
_EFFORTS = {"low", "medium", "high", "xhigh", "max"}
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
            details["strict_resume"] = type(health.get(STRICT_RESUME_CAPABILITY)) is int and health[STRICT_RESUME_CAPABILITY] == 1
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


def _native_entries(root, provider_id):
    """Read a bounded tail of the target transcript for in-memory verification."""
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
        return [json.loads(line) for line in tail.splitlines()]
    except (OSError, ValueError, RecursionError):
        return None


def _native_model(root, provider_id, user_step):
    last_input = None
    models = set()
    try:
        for row in _native_entries(root, provider_id) or ():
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
    except AttributeError:
        pass
    return None


def _timestamp(value):
    if not isinstance(value, str):
        raise ValueError
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError
    return parsed.timestamp()


def _meter_windows(meter):
    return {f"{meter}-{kind}" for kind in _DURATIONS}


def _meter_for_model(model):
    return next((meter for meter, prefixes in _METER_PREFIXES.items() if model.startswith(prefixes)), None)


class AntigravityAdapter:
    def __init__(self, client, clock=time.time):
        self.client, self.clock = client, clock
        self.snapshot = None

    def capabilities(self):
        return Capability("antigravity", "observe", quota_read=True, notes=EVIDENCE_GAPS)

    def read_quota(self, scope=None):
        if scope is None:
            return self._read_unbound()
        snapshot = self.snapshot or QuotaSnapshot("antigravity", None, self.clock(), "unknown")
        if not isinstance(scope, MeterScope) or scope.provider != "antigravity" or scope.meter not in _METER_PREFIXES:
            return replace(snapshot, status="unknown", reason=EVIDENCE_GAPS[1])
        windows = tuple(window for window in snapshot.windows if window.bucket_id in _meter_windows(scope.meter))
        if snapshot.status != "observed":
            return replace(snapshot, scope=scope)
        if ({window.bucket_id for window in windows} != _meter_windows(scope.meter)
                or any(window.resets_at is None for window in windows)):
            return replace(snapshot, scope=scope, windows=windows, status="unknown", reason=EVIDENCE_GAPS[1])
        return replace(snapshot, scope=scope, windows=windows, status="available", reason=None)

    def _read_unbound(self):
        # The installed route calls the documented CLI usage operation.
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
                    if identifier in _METER_BUCKETS and _METER_BUCKETS[identifier] != kind:
                        return replace(unavailable, reason=EVIDENCE_GAPS[1])
                    ids.add(identifier)
                    reset = _timestamp(bucket["resetTime"])
                    windows.append(QuotaWindow(identifier, kind, kind, _DURATIONS[kind],
                                               used_percent=round((1 - fraction) * 100, 6),
                                               resets_at=reset if reset > 0 else None))
                group_ids = {bucket["id"] for bucket in buckets}
                if any(group_ids & _meter_windows(meter) and group_ids != _meter_windows(meter)
                       for meter in _METER_PREFIXES):
                    return replace(unavailable, reason=EVIDENCE_GAPS[1])
        except (KeyError, TypeError, ValueError, OverflowError):
            return unavailable
        return replace(unavailable, observed_at=observed_at, status="observed", windows=tuple(windows), reason=None)

    def classify_terminal(self, event):
        if event.kind == "failed" and event.error_code == "operator_attested_quota" and event.confirmed:
            return Interruption("quota", event.bucket_ids, source="operator_attested", confirmed=True)
        if event.kind in {"failed", "observed"}:
            return Interruption(EVIDENCE_GAPS[0], source="cloudcli_observation", resumable=False)
        return None

    def validate_resume(self, session):
        if session.settings_verified and isinstance(session.scope, MeterScope):
            return Decision("ready", "antigravity_original_options_confirmed")
        return Decision("attention", EVIDENCE_GAPS[2])

    def verified_meters(self):
        return [meter for meter in _METER_PREFIXES
                if self.read_quota(MeterScope("antigravity", meter)).status == "available"]

    def decide_readiness(self, interruption, snapshot, session, now):
        if (not isinstance(session.scope, MeterScope) or snapshot.scope != session.scope
                or set(interruption.bucket_ids) != _meter_windows(session.scope.meter)
                or snapshot.status != "available"):
            return Decision("retry", snapshot.reason or EVIDENCE_GAPS[1])
        blocked = tuple(window for window in snapshot.windows if window.used_percent >= 100)
        if not blocked:
            return Decision("ready", "antigravity_quota_available")
        reset = max(window.resets_at for window in blocked)
        if reset > now:
            return Decision("wait", "antigravity_quota_still_limited", reset, blocked)
        return Decision("retry", "antigravity_quota_reset_unconfirmed", blocking_windows=blocked)


def _session_evidence(client, runtime, session):
    result = {
        "app_id": session.app_id, "provider_id": session.provider_id, "project_path": session.project_path,
        "running": session.running, "background": session.background_active, "archived": session.archived,
        **inspect_native(runtime.native_root, session),
    }
    if result["mapping"] != "matched":
        return result
    try:
        selection = client._data(f"/api/providers/antigravity/sessions/{_segment(session.app_id)}/active-model")
    except CloudCLIError:
        selection = {}
    if (selection.get("sessionId"), selection.get("provider"), selection.get("source")) == (
        session.app_id, "antigravity", "session",
    ):
        options = {name: selection.get(name) for name in ("model", "effort", "permissionMode")}
        if all(isinstance(value, str) and _MODEL_ID.fullmatch(value) for value in options.values()):
            result["stored_options"] = options
    step = result["native_user_step"]
    if step is not None and result["native_active"] is False:
        result["native_model"] = _native_model(runtime.native_root, session.provider_id, step)
    return result


def inspect_session(client, runtime, app_id):
    session = client.session_state(app_id)
    if session is None or session.provider != "antigravity":
        return {"mapping": "antigravity_app_session_unverified"}
    return _session_evidence(client, runtime, session)


def resume_target(client, runtime, app_id):
    try:
        session = client.session_state(app_id)
        if session is None or session.provider != "antigravity":
            return None
        evidence = _session_evidence(client, runtime, session)
    except CloudCLIError:
        return None
    step = evidence.get("native_user_step")
    if evidence["mapping"] != "matched" or type(step) is not int:
        return session
    current = replace(session, latest_turn_id=f"agy:{session.provider_id}:{step}",
                      background_active=session.background_active or evidence["native_active"])
    options = evidence.get("stored_options", {})
    model, effort, mode = (options.get(field) for field in ("model", "effort", "permissionMode"))
    meter = _meter_for_model(model) if model else None
    native_model = f"{model}-{effort}"
    if (not meter or effort not in _EFFORTS or mode not in _PERMISSION_MODES
            or evidence["native_active"] is not False or evidence["native_killed"]
            or evidence.get("native_model") not in {None, native_model}):
        return replace(current, settings_reason=EVIDENCE_GAPS[2])
    return replace(
        current, model=model, effort=effort, permission_mode=mode, latest_status="failed",
        scope=MeterScope("antigravity", meter), settings_verified=True,
        effective_options={"native_model":native_model, "native_step":step},
    )


def supported_model(client, session):
    try:
        catalog = client._data("/api/providers/antigravity/models")
        if catalog.get("provider") != "antigravity":
            return False
        matching = [option for option in catalog["models"]["OPTIONS"] if option.get("value") == session.model]
        return (len(matching) == 1 and matching[0].get("isCustom") is False
                and any(tier.get("value") == session.effort for tier in matching[0]["effort"]["values"]))
    except (CloudCLIError, AttributeError, KeyError, TypeError):
        return False


def confirm_resume(client, runtime, original, sent_after, message):
    """Confirm the immediate successor by exact input and actual native model."""
    try:
        current = client.session_state(original.app_id)
        if (current is None or current.provider != original.provider or current.provider_id != original.provider_id
                or current.project_id != original.project_id or current.project_path != original.project_path
                or inspect_native(runtime.native_root, current)["mapping"] != "matched"):
            return None
        original_step = original.effective_options["native_step"]
        expected = original.effective_options["native_model"]
        anchored = False
        started_at = None
        for row in _native_entries(runtime.native_root, original.provider_id) or ():
            kind, step = row.get("type"), row.get("step_index")
            if type(step) is not int:
                continue
            if kind == "USER_INPUT" and step == original_step:
                anchored = True
            elif kind == "USER_INPUT" and step > original_step:
                if not anchored or started_at is not None:
                    return None
                text = row.get("content")
                if not isinstance(text, str) or message not in text:
                    return None
                started_at = _timestamp(row["created_at"])
                if started_at < sent_after - 1:
                    return None
            elif kind == "PLANNER_RESPONSE" and started_at is not None:
                return started_at if row.get("model") == expected else "antigravity_native_model_changed"
    except (CloudCLIError, AttributeError, KeyError, TypeError, ValueError, OverflowError):
        pass
    return None


def send_resume(client, runtime, public, installation, original, message, timeout):
    """Send on the fork's explicitly supported strict path after the local claim."""
    request = re.search(r"\[CloudCLIAutoResume:([0-9a-f]{32})\]$", message)
    facts = runtime.inspect(public)
    if not request or facts != installation or facts["status"] != "verified" or not facts.get("strict_resume"):
        return ResumeReceipt("not_sent", "antigravity_strict_resume_unavailable")
    if not supported_model(client, original):
        return ResumeReceipt("not_sent", "antigravity_model_or_effort_unverified")
    try:
        socket = client._open_socket()
    except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError):
        return ResumeReceipt("not_sent", "antigravity_transport_unavailable")
    try:
        if resume_target(client, runtime, original.app_id) != original:
            return ResumeReceipt("not_sent", "antigravity_original_turn_changed")
        options = original.effective_options
        request_id = request[1]
        socket.send(json.dumps({
            "type": "chat.send", "sessionId": original.app_id, "content": message,
            "options": {"model": original.model, "effort": original.effort, "permissionMode": original.permission_mode},
            "strictAntigravityResume": {
                "requestId": request_id, "nativeId": original.provider_id, "projectPath": original.project_path,
                "nativeStep": options["native_step"], "nativeModel": options["native_model"],
            },
        }))
        deadline = time.monotonic() + timeout
        for _ in range(64):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            frame = json.loads(socket.recv(timeout=remaining))
            if not isinstance(frame, dict) or frame.get("sessionId") != original.app_id:
                continue
            if frame.get("kind") == "strict_resume_accepted" and (
                frame.get("requestId"), frame.get("nativeId")
            ) == (request_id, original.provider_id) and isinstance(frame.get("runId"), str):
                return ResumeReceipt("accepted", "antigravity_fork_run_registered")
            if frame.get("kind") == "protocol_error":
                if frame.get("code") == "RUN_IN_PROGRESS":
                    return ResumeReceipt("conflict", "cloudcli_run_in_progress")
                if frame.get("code") in {"STRICT_RESUME_TARGET_CHANGED", "STRICT_RESUME_UNAVAILABLE", "SESSION_NOT_FOUND"}:
                    return ResumeReceipt("rejected", "antigravity_resume_target_rejected")
                break
    except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError, RecursionError):
        pass
    finally:
        try:
            socket.close()
        except (OSError, WebSocketException):
            pass
    return ResumeReceipt("ambiguous", "antigravity_receipt_unavailable")
