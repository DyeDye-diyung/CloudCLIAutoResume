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
FORK_PACKAGE_NAMES = frozenset({"cloudcli", "@azrael/cloudcli"})
MIN_UPGRADED_FORK_VERSION = (2, 32, 0)
MAX_MAJOR_FORK_VERSION = 3
STRICT_RESUME_CAPABILITY = "antigravityStrictResume"
STRICT_UNRESTRICTED_CAPABILITY = "antigravityStrictUnrestrictedResume"
STRUCTURED_QUOTA_CAPABILITY = "antigravityStructuredQuota"
STRUCTURED_QUOTA_ERROR_CODE = "antigravity_model_quota_exhausted"
STRUCTURED_CREDITS_ERROR_CODE = "antigravity_credits_exhausted"
_TRANSIENT_STARTUP_STATUSES = frozenset({
    "instance_marker_unavailable",
    "fork_health_unavailable",
    "fork_listener_unverified",
})
EVIDENCE_GAPS = (
    "antigravity_terminal_reason_unverified",
    "antigravity_meter_unverified",
    "antigravity_effective_settings_unverified",
    "antigravity_request_and_native_turn_unverified",
)
_VERSION = re.compile(r"[0-9]{1,5}\.[0-9]{1,5}\.[0-9]{1,5}")
_BUCKET = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}")
_MODEL_ID = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}")
_MACHINE_REASON = re.compile(r"^[A-Z][A-Z0-9_]{2,63}$")
_NATIVE_MAX_BYTES = 64 * 1024 * 1024
_DURATIONS = {"5h": 300, "weekly": 10080}
_METER_PREFIXES = {"gemini": ("gemini-",), "3p": ("claude-", "gpt-")}
_METER_BUCKETS = {f"{meter}-{kind}": kind for meter in _METER_PREFIXES for kind in _DURATIONS}
_PERMISSION_MODES = {"default", "acceptEdits", "plan", "bypassPermissions"}
_EFFORTS = {"low", "medium", "high", "xhigh", "max"}
_PROVIDER_MODULE = Path("modules/providers/list/antigravity")
_FORK_MODULES = (
    Path("index.js"),
    Path("modules/providers/provider.routes.js"),
    Path("modules/websocket/services/chat-websocket.service.js"),
    *(_PROVIDER_MODULE / f"antigravity-{name}.js"
      for name in ("acp-session-manager", "runtime.provider", "engine-path", "quota.provider")),
    Path("shared/normalized-message-contract.js"),
    Path("shared/utils.js"),
    Path("modules/websocket/services/chat-run-registry.service.js"),
)


_UPGRADED_FORK_MODULES = (
    _PROVIDER_MODULE / "antigravity-turn-provenance.js",
)


def _parse_version_tuple(version):
    return tuple(map(int, version.split(".")))


def _supported_fork_version(version):
    if version == FORK_VERSION:
        return True
    parsed = _parse_version_tuple(version)
    return MIN_UPGRADED_FORK_VERSION <= parsed < (MAX_MAJOR_FORK_VERSION, 0, 0)


def _tracked_fork_modules(version):
    if _parse_version_tuple(version) >= MIN_UPGRADED_FORK_VERSION:
        return (*_FORK_MODULES, *_UPGRADED_FORK_MODULES)
    return _FORK_MODULES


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

    def is_orchestrated_worker(self, app_id: str, *, on_unknown=False) -> bool:
        """Return True when app_id belongs to an orchestrated execution worker task."""
        if not isinstance(app_id, str) or not app_id:
            return on_unknown
        database = self.root / "state/auth.db"
        try:
            if not database.is_file() or database.is_symlink():
                return on_unknown
            with closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True, timeout=2.0)) as conn:
                row = conn.execute(
                    "SELECT 1 FROM execution_tasks WHERE worker_session_id = ? LIMIT 1",
                    (app_id,),
                ).fetchone()
                return row is not None
        except (OSError, sqlite3.Error, ValueError):
            return on_unknown

    def inspect(self, public_client, *, startup_wait=0.0, sleep=time.sleep, clock=time.monotonic):
        """Compare the marker, installation and actual process independently."""
        app, state = self.root / "app", self.root / "state"
        entry = app / "dist-server/server/index.js"
        try:
            identity = [_directory_id(path) for path in (self.root, state, self.native_root)]
            _directory_id(app)
            if not entry.is_file():
                return {"status": "fork_layout_unavailable"}
        except (OSError, ValueError):
            return {"status": "fork_layout_unavailable"}
        database = state / "auth.db"
        try:
            if database.resolve(strict=True) != database or not database.is_file():
                return {"status": "instance_database_unverified"}
            info = database.stat()
            if info.st_uid != os.getuid():
                return {"status": "instance_database_unverified"}
            identity.append([str(database), info.st_dev, info.st_ino])
        except (OSError, ValueError):
            return {"status": "instance_database_unverified"}
        try:
            manifest = _object_file(app / "package.json")
            version = manifest.get("version")
            if (manifest.get("name") not in FORK_PACKAGE_NAMES or not isinstance(version, str)
                    or not _VERSION.fullmatch(version)):
                return {"status": "fork_installation_unverified"}
            tracked_modules = _tracked_fork_modules(version)
            fork_generation = [_file_version(app / "package.json"),
                               *(_file_version(entry.parent / name) for name in tracked_modules)]
        except (OSError, ValueError):
            return {"status": "fork_installation_unverified"}
        try:
            agy = self.agy.resolve(strict=True)
            if not agy.is_file() or agy.stat().st_uid != os.getuid():
                return {"status": "agy_installation_unverified", "fork_version": version}
            identity.append(str(agy))
            generation = _file_version(agy)
        except (OSError, ValueError):
            return {"status": "agy_installation_unverified", "fork_version": version}
        if generation != self._agy_generation:
            try:
                result = subprocess.run([str(agy), "--version"], check=True, timeout=5,
                                        stdin=subprocess.DEVNULL, capture_output=True, text=True)
                agy_version = result.stdout.strip()
                if not _VERSION.fullmatch(agy_version):
                    return {"status": "agy_version_unverified", "fork_version": version}
                self._agy_generation, self._agy_version = generation, agy_version
            except (OSError, ValueError, subprocess.SubprocessError):
                return {"status": "agy_version_unverified", "fork_version": version}
        base_details = {"fork_version": version, "agy_version": self._agy_version}
        if not _supported_fork_version(version) or _parse_version_tuple(self._agy_version) < (1, 5, 22):
            return {**base_details, "status": "fork_or_agy_contract_unverified"}

        def probe_once():
            nonlocal fork_generation
            try:
                marker = _object_file(state / "local-server.json")
            except (OSError, ValueError):
                return {**base_details, "status": "instance_marker_unavailable"}
            pid = marker.get("pid")
            if (type(pid) is not int or pid <= 1 or marker.get("host") != "127.0.0.1"
                    or marker.get("port") != 3102 or marker.get("appRoot") != str(app)
                    or marker.get("installMode") != "npm"):
                return {**base_details, "status": "instance_marker_unverified"}
            try:
                health = public_client._get("/health")
            except CloudCLIError as error:
                if error.status in (None, 502, 503, 504):
                    return {**base_details, "status": "fork_health_unavailable"}
                return {**base_details, "status": "fork_health_mismatch"}
            if not isinstance(health, dict) or health.get("version") != version or health.get("status") != "ok":
                return {**base_details, "status": "fork_health_mismatch"}
            details = {
                **base_details,
                "strict_resume": (
                    type(health.get(STRICT_RESUME_CAPABILITY)) is int
                    and health[STRICT_RESUME_CAPABILITY] == 1
                ),
            }
            details["strict_unrestricted_resume"] = (
                details["strict_resume"]
                and type(health.get(STRICT_UNRESTRICTED_CAPABILITY)) is int
                and health[STRICT_UNRESTRICTED_CAPABILITY] == 1
            )
            quota_cap = health.get(STRUCTURED_QUOTA_CAPABILITY)
            structured_quota_version = (
                quota_cap if type(quota_cap) is int and quota_cap in {1, 2} else 0
            )
            details["structured_quota"] = structured_quota_version >= 1
            details["structured_quota_version"] = structured_quota_version
            try:
                fork_generation = [_file_version(app / "package.json"),
                                   *(_file_version(entry.parent / name) for name in tracked_modules)]
            except OSError:
                return {**details, "status": "fork_installation_unverified"}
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
            return {
                **details, "status": "verified", "identity": identity, "process": process,
                "fork_generation": fork_generation, "agy_generation": generation,
            }

        deadline = clock() + max(0.0, float(startup_wait))
        while True:
            outcome = probe_once()
            if outcome["status"] == "verified" or outcome["status"] not in _TRANSIENT_STARTUP_STATUSES:
                return outcome
            remaining = deadline - clock()
            if remaining <= 0:
                return outcome
            sleep(min(0.25, max(0.01, remaining)))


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


def _read_varint(buffer, offset):
    value = 0
    shift = 0
    length = len(buffer)
    while offset < length:
        byte = buffer[offset]
        offset += 1
        value |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return value, offset
        shift += 7
        if shift > 63:
            raise ValueError("invalid protobuf varint")
    raise ValueError("truncated protobuf varint")


def _iter_proto_fields(buffer):
    offset = 0
    length = len(buffer)
    while offset < length:
        tag, offset = _read_varint(buffer, offset)
        field_no, wire = tag >> 3, tag & 0x07
        if field_no <= 0:
            raise ValueError("invalid protobuf field number")
        if wire == 0:
            value, offset = _read_varint(buffer, offset)
            yield field_no, wire, value
        elif wire == 1:
            if offset + 8 > length:
                raise ValueError("truncated protobuf fixed64")
            yield field_no, wire, buffer[offset:offset + 8]
            offset += 8
        elif wire == 2:
            size, offset = _read_varint(buffer, offset)
            if offset + size > length:
                raise ValueError("truncated protobuf bytes")
            yield field_no, wire, buffer[offset:offset + size]
            offset += size
        elif wire == 5:
            if offset + 4 > length:
                raise ValueError("truncated protobuf fixed32")
            yield field_no, wire, buffer[offset:offset + 4]
            offset += 4
        else:
            raise ValueError("unsupported protobuf wire type")


def _classify_machine_reason(token: str) -> str:
    if token == "QUOTA_EXHAUSTED":
        return "quota"
    if token in {"INSUFFICIENT_G1_CREDITS_BALANCE", "PREPAID_BALANCE_EXHAUSTED"}:
        return "credits"
    return "other"


def _collect_rpc_detail_categories(items, categories: set[str]) -> None:
    for item in items:
        if not isinstance(item, dict):
            categories.add("invalid")
            continue
        type_url = item.get("@type")
        if not isinstance(type_url, str) or not type_url.strip():
            categories.add("invalid")
            continue
        if not type_url.strip().endswith("/google.rpc.ErrorInfo"):
            continue
        reason = item.get("reason")
        if not isinstance(reason, str) or not reason.strip():
            categories.add("invalid")
            continue
        token = reason.strip()
        if not _MACHINE_REASON.fullmatch(token):
            categories.add("invalid")
            continue
        categories.add(_classify_machine_reason(token))


def _classify_cortex_error_details(details_bytes):
    is_benign = False
    http_codes: set[int] = set()
    details_values: list[str] = []
    rpc_details: list[str] = []
    for field_no, wire, value in _iter_proto_fields(details_bytes):
        if wire == 0:
            if field_no == 4 and bool(value):
                is_benign = True
            elif field_no == 7 and int(value) > 0:
                http_codes.add(int(value))
        elif wire == 2:
            if field_no == 5:
                text = bytes(value).decode("utf-8", "replace").strip()
                if text:
                    details_values.append(text)
            elif field_no == 10:
                rpc_details.append(bytes(value).decode("utf-8", "replace").strip())
    if is_benign:
        return "non_quota_error"
    categories: set[str] = set()
    for raw_item in rpc_details:
        if not raw_item:
            categories.add("invalid")
            continue
        try:
            parsed = json.loads(raw_item)
        except (ValueError, RecursionError):
            categories.add("invalid")
            continue
        _collect_rpc_detail_categories([parsed], categories)
    for detail_val in details_values:
        if _MACHINE_REASON.fullmatch(detail_val):
            if detail_val != "RESOURCE_EXHAUSTED":
                categories.add(_classify_machine_reason(detail_val))
        elif detail_val.startswith("{"):
            try:
                parsed_detail = json.loads(detail_val)
            except (ValueError, RecursionError):
                continue
            if isinstance(parsed_detail, dict):
                err_obj = (
                    parsed_detail.get("error")
                    if isinstance(parsed_detail.get("error"), dict)
                    else parsed_detail
                )
                nested_details = err_obj.get("details")
                if isinstance(nested_details, list):
                    _collect_rpc_detail_categories(nested_details, categories)
    if "quota" in categories and http_codes and not http_codes <= {8, 429}:
        categories.add("http_status_conflict")
    if not categories:
        return "machine_code_missing"
    if len(categories) > 1 or "invalid" in categories or "http_status_conflict" in categories:
        return "conflicting_error_codes"
    if categories == {"quota"}:
        return STRUCTURED_QUOTA_ERROR_CODE
    if categories == {"credits"}:
        return STRUCTURED_CREDITS_ERROR_CODE
    return "non_quota_error"


def _classify_cortex_error_step(payload):
    if not isinstance(payload, (bytes, bytearray, memoryview)):
        return True, "turn_error_step_unverified"
    try:
        raw = memoryview(payload)
        error_message_bytes = None
        for field_no, wire, value in _iter_proto_fields(raw):
            if field_no == 24 and wire == 2:
                error_message_bytes = value
        if error_message_bytes is None:
            return False, None
        details_bytes = None
        should_show_model = False
        should_show_user = False
        for field_no, wire, value in _iter_proto_fields(error_message_bytes):
            if field_no == 3 and wire == 2:
                details_bytes = value
            elif field_no == 4 and wire == 0:
                should_show_model = bool(value)
            elif field_no == 5 and wire == 0:
                should_show_user = bool(value)
        if not should_show_user or should_show_model or details_bytes is None:
            return False, None
        return True, _classify_cortex_error_details(details_bytes)
    except ValueError:
        return True, "turn_error_step_unverified"


def classify_native_turn_error(root, provider_id, user_step):
    """Verify the exact native trajectory SQLite error step after user_step."""
    try:
        if (
            not isinstance(provider_id, str)
            or str(UUID(provider_id)) != provider_id
            or type(user_step) is not int
            or user_step < 0
        ):
            return "native_turn_arguments_unverified"
        conversations_dir = (root / "conversations").resolve(strict=True)
        if conversations_dir.parent != root.resolve(strict=True) or not conversations_dir.is_dir():
            return "native_conversation_db_unavailable"
        candidate = conversations_dir / f"{provider_id}.db"
        if not candidate.exists() or candidate.is_symlink():
            return "native_conversation_db_unavailable"
        db = candidate.resolve(strict=True)
        info = db.stat()
        if db != candidate or not db.is_file() or info.st_size <= 0 or info.st_size > _NATIVE_MAX_BYTES:
            return "native_conversation_db_unavailable"
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=0.5)) as connection:
            anchor = connection.execute(
                "SELECT step_type FROM steps WHERE idx = ? LIMIT 1",
                (user_step,),
            ).fetchone()
            if anchor is None or anchor[0] != 14:
                return "turn_user_step_missing"
            rows = connection.execute(
                "SELECT idx, step_type, step_format, step_payload FROM steps WHERE idx > ? ORDER BY idx ASC LIMIT 4096",
                (user_step,),
            ).fetchall()
        if len(rows) >= 4096:
            return "turn_error_step_unverified"
        terminal_codes: set[str] = set()
        for _, step_type, step_format, step_payload in rows:
            if step_type == 14:
                return "superseded_by_newer_turn"
            if step_type == 15:
                terminal_codes.clear()
            elif step_type == 17:
                if step_format != 0:
                    return "turn_error_step_unverified"
                is_terminal, code = _classify_cortex_error_step(step_payload)
                if is_terminal:
                    terminal_codes.add(code or "non_quota_error")
        if not terminal_codes:
            return "turn_error_step_missing"
        if len(terminal_codes) > 1:
            return "conflicting_error_codes"
        return next(iter(terminal_codes))
    except (AttributeError, TypeError, OSError, ValueError, sqlite3.Error):
        return "native_conversation_db_unavailable"


def _native_db_user_steps(root, provider_id):
    try:
        conversations_dir = (root / "conversations").resolve(strict=True)
        if conversations_dir.parent != root.resolve(strict=True) or not conversations_dir.is_dir():
            return None
        candidate = conversations_dir / f"{provider_id}.db"
        if not candidate.exists() or candidate.is_symlink():
            return None
        db = candidate.resolve(strict=True)
        info = db.stat()
        if db != candidate or not db.is_file() or info.st_size <= 0 or info.st_size > _NATIVE_MAX_BYTES:
            return None
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True, timeout=0.5)) as connection:
            rows = connection.execute(
                "SELECT idx FROM steps WHERE step_type = 14 ORDER BY idx ASC LIMIT 4096"
            ).fetchall()
        if len(rows) >= 4096:
            return None
        return [row[0] for row in rows if type(row[0]) is int and row[0] >= 0]
    except (OSError, ValueError, sqlite3.Error):
        return None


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
        native_user_step = step if type(step) is int and step >= 0 else None
        db_user_steps = _native_db_user_steps(root, session.provider_id)
        if step == -1 and active == 0 and killed == 0:
            entries = _native_entries(root, session.provider_id)
            if entries:
                user_steps = [row.get("step_index") for row in entries if row.get("type") == "USER_INPUT"]
                if user_steps == [0] and (not db_user_steps or db_user_steps == [0]):
                    native_user_step = 0
            elif db_user_steps == [0]:
                native_user_step = 0
        if native_user_step is not None and db_user_steps and db_user_steps[-1] > native_user_step:
            return {"mapping": "native_step_out_of_sync"}
        return {"mapping": "matched", "native_user_step": native_user_step,
                "native_active": {0: False, 1: True}.get(active), "native_killed": killed == 1}
    except (AttributeError, TypeError, OSError, ValueError, sqlite3.Error):
        return {"mapping": "native_data_unavailable"}


def _native_entries(root, provider_id):
    """Stream the target compact transcript within a bounded size budget."""
    path = root / "brain" / provider_id / ".system_generated/logs/transcript.jsonl"
    try:
        if path.resolve(strict=True) != path or not path.is_file():
            return None
        entries = []
        with path.open("rb") as stream:
            if os.fstat(stream.fileno()).st_size > _NATIVE_MAX_BYTES:
                return None
            for raw_line in stream:
                if not raw_line.strip():
                    continue
                row = json.loads(raw_line)
                if not isinstance(row, dict):
                    return None
                kind = row.get("type")
                if kind == "USER_INPUT":
                    entries.append({
                        "type": kind,
                        "step_index": row.get("step_index"),
                        "content": row.get("content"),
                        "created_at": row.get("created_at"),
                    })
                elif kind == "PLANNER_RESPONSE":
                    entries.append({
                        "type": kind,
                        "step_index": row.get("step_index"),
                        "model": row.get("model"),
                    })
        return entries
    except (OSError, ValueError, RecursionError):
        return None


def _native_turn(root, provider_id, user_step):
    last_input = None
    models = set()
    created_at = None
    try:
        for row in _native_entries(root, provider_id) or ():
            kind = row.get("type")
            step = row.get("step_index")
            if kind == "USER_INPUT":
                last_input = step if type(step) is int and step >= 0 else None
                models.clear()
                created_at = row.get("created_at")
            elif kind == "PLANNER_RESPONSE" and last_input == user_step:
                model = row.get("model")
                if type(step) is not int or step <= user_step or not isinstance(model, str):
                    return None, None
                if not _MODEL_ID.fullmatch(model):
                    return None, None
                models.add(model)
        if last_input == user_step and len(models) == 1:
            return models.pop(), created_at
    except AttributeError:
        pass
    return None, None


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


def meter_diagnostics_from_snapshot(snapshot, *, meter_reasons=None, freshness=120, now=None):
    """Evaluate each known model-family meter independently from an unbound snapshot."""
    meter_reasons = meter_reasons or {}
    if snapshot is None:
        return {
            "verified_meters": [],
            "limited_meters": [],
            "unverified_meters": {meter: "antigravity_quota_unavailable" for meter in _METER_PREFIXES},
            "meter_status": {
                meter: {"status": "unknown", "limited": False, "reason": "antigravity_quota_unavailable", "resets_at": None}
                for meter in _METER_PREFIXES
            },
        }
    if isinstance(snapshot, QuotaSnapshot):
        status = snapshot.status
        reason = snapshot.reason
        observed_at = snapshot.observed_at
        raw_windows = [
            {"bucket_id": w.bucket_id, "used_percent": w.used_percent, "resets_at": w.resets_at}
            for w in snapshot.windows
        ]
    else:
        status = snapshot.get("status", "unknown")
        reason = snapshot.get("reason")
        observed_at = snapshot.get("observed_at")
        raw_windows = list(snapshot.get("windows") or ())
    if status != "observed":
        fallback = reason or ("antigravity_cloudcli_auth_required" if status == "auth_required" else "antigravity_quota_unavailable")
        return {
            "verified_meters": [],
            "limited_meters": [],
            "unverified_meters": {meter: meter_reasons.get(meter) or fallback for meter in _METER_PREFIXES},
            "meter_status": {
                meter: {"status": status, "limited": False, "reason": meter_reasons.get(meter) or fallback, "resets_at": None}
                for meter in _METER_PREFIXES
            },
        }
    if now is not None and (type(observed_at) not in (int, float) or not -1 <= now - observed_at < freshness):
        return {
            "verified_meters": [],
            "limited_meters": [],
            "unverified_meters": {meter: "antigravity_quota_snapshot_stale" for meter in _METER_PREFIXES},
            "meter_status": {
                meter: {"status": "unknown", "limited": False, "reason": "antigravity_quota_snapshot_stale", "resets_at": None}
                for meter in _METER_PREFIXES
            },
        }
    verified_meters = []
    limited_meters = []
    unverified_meters = {}
    meter_status = {}
    for meter in _METER_PREFIXES:
        expected = _meter_windows(meter)
        mw = [w for w in raw_windows if isinstance(w, dict) and w.get("bucket_id") in expected]
        if {w.get("bucket_id") for w in mw} != expected or len(mw) != len(expected):
            m_reason = meter_reasons.get(meter) or "antigravity_quota_windows_unverified"
            unverified_meters[meter] = m_reason
            meter_status[meter] = {"status": "unknown", "limited": False, "reason": m_reason, "resets_at": None}
            continue
        if any(
            type(w.get("used_percent")) not in (int, float)
            or not math.isfinite(w["used_percent"])
            or not 0 <= w["used_percent"] <= 100
            for w in mw
        ):
            m_reason = meter_reasons.get(meter) or "antigravity_quota_fraction_unverified"
            unverified_meters[meter] = m_reason
            meter_status[meter] = {"status": "unknown", "limited": False, "reason": m_reason, "resets_at": None}
            continue
        if any(
            type(w.get("resets_at")) not in (int, float)
            or not math.isfinite(w["resets_at"])
            or w["resets_at"] <= 0
            for w in mw
        ):
            m_reason = meter_reasons.get(meter) or "antigravity_quota_reset_unverified"
            unverified_meters[meter] = m_reason
            meter_status[meter] = {"status": "unknown", "limited": False, "reason": m_reason, "resets_at": None}
            continue
        blocked = [w for w in mw if w["used_percent"] >= 100]
        limited = bool(blocked)
        resets_at = max((w["resets_at"] for w in blocked), default=min(w["resets_at"] for w in mw))
        verified_meters.append(meter)
        if limited:
            limited_meters.append(meter)
        meter_status[meter] = {
            "status": "limited" if limited else "available",
            "limited": limited,
            "reason": "antigravity_quota_still_limited" if limited else None,
            "resets_at": resets_at,
        }
    return {
        "verified_meters": verified_meters,
        "limited_meters": limited_meters,
        "unverified_meters": unverified_meters,
        "meter_status": meter_status,
    }


def _parse_provenance(raw):
    if not isinstance(raw, dict):
        return None
    session_id = raw.get("sessionId")
    native_id = raw.get("nativeId")
    project_path = raw.get("projectPath")
    native_step = raw.get("nativeStep")
    native_model = raw.get("nativeModel")
    permission_mode = raw.get("permissionMode")
    skip_permissions = raw.get("skipPermissions")
    revoked = raw.get("unrestrictedRevoked")
    if (
        not isinstance(session_id, str) or not session_id
        or not isinstance(native_id, str) or not native_id
        or not isinstance(project_path, str) or not project_path.startswith("/")
        or type(native_step) is not int or native_step < 0
        or (native_model is not None and (not isinstance(native_model, str) or not _MODEL_ID.fullmatch(native_model)))
        or permission_mode not in _PERMISSION_MODES
        or type(skip_permissions) is not bool
        or type(revoked) is not bool
    ):
        return None
    try:
        if str(UUID(native_id)) != native_id:
            return None
    except ValueError:
        return None
    return {
        "sessionId": session_id,
        "nativeId": native_id,
        "projectPath": project_path,
        "nativeStep": native_step,
        "nativeModel": native_model,
        "permissionMode": permission_mode,
        "skipPermissions": skip_permissions,
        "unrestrictedRevoked": revoked,
    }


class AntigravityAdapter:
    def __init__(self, client, clock=time.time, *, interruption_policy="operator_attested"):
        self.client, self.clock = client, clock
        self.interruption_policy = interruption_policy
        self.snapshot = None
        self._meter_reasons = {}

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
            return replace(snapshot, scope=scope, windows=windows,
                           reason=self._meter_reasons.get(scope.meter) or snapshot.reason or EVIDENCE_GAPS[1])
        if {window.bucket_id for window in windows} != _meter_windows(scope.meter):
            reason = self._meter_reasons.get(scope.meter)
            if reason not in {"antigravity_quota_fraction_unverified", "antigravity_quota_windows_unverified"}:
                reason = "antigravity_quota_windows_unverified"
            return replace(snapshot, scope=scope, windows=windows, status="unknown", reason=reason)
        if any(window.used_percent is None or not 0 <= window.used_percent <= 100 for window in windows):
            return replace(snapshot, scope=scope, windows=windows, status="unknown",
                           reason="antigravity_quota_fraction_unverified")
        if any(window.resets_at is None or window.resets_at <= 0 for window in windows):
            return replace(snapshot, scope=scope, windows=windows, status="unknown",
                           reason="antigravity_quota_reset_unverified")
        return replace(snapshot, scope=scope, windows=windows, status="available", reason=None)

    def _read_unbound(self):
        # The installed route calls the documented CLI usage operation.
        path = "/api/providers/quota?provider=antigravity&refresh=true"
        now = self.clock()
        unavailable = QuotaSnapshot("antigravity", None, now, "unknown", source="cloudcli_agy_usage",
                                    reason="antigravity_quota_unavailable")
        self._meter_reasons = {}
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
            seen_ids = set()
            seen_meters = set()
            for group in groups:
                if not isinstance(group, dict):
                    return unavailable
                buckets = group.get("buckets")
                if not isinstance(buckets, list) or len(buckets) > 16:
                    return unavailable
                group_ids = set()
                for bucket in buckets:
                    if not isinstance(bucket, dict):
                        return unavailable
                    identifier = bucket.get("id")
                    kind = bucket.get("window")
                    if not isinstance(identifier, str) or not _BUCKET.fullmatch(identifier) or not isinstance(kind, str):
                        return unavailable
                    if identifier in seen_ids:
                        return replace(unavailable, reason="antigravity_quota_duplicate_bucket")
                    if identifier in _METER_BUCKETS and _METER_BUCKETS[identifier] != kind:
                        return replace(unavailable, reason=EVIDENCE_GAPS[1])
                    seen_ids.add(identifier)
                    group_ids.add(identifier)
                touched = {meter for meter in _METER_PREFIXES if group_ids & _meter_windows(meter)}
                if len(touched) > 1:
                    return replace(unavailable, reason=EVIDENCE_GAPS[1])
                if len(touched) == 1:
                    meter = next(iter(touched))
                    if meter in seen_meters or (group_ids - _meter_windows(meter)):
                        return replace(unavailable, reason=EVIDENCE_GAPS[1])
                    seen_meters.add(meter)

            windows = []
            meter_reasons = {}
            group_issues = []
            verified_known = 0
            for group in groups:
                buckets = group["buckets"]
                group_ids = {bucket["id"] for bucket in buckets}
                meter = next((m for m in _METER_PREFIXES if group_ids & _meter_windows(m)), None)
                complete_windows = (
                    len(buckets) == 2
                    and {bucket["window"] for bucket in buckets} == _DURATIONS.keys()
                    and (meter is None or group_ids == _meter_windows(meter))
                )
                group_windows = []
                group_reason = None if complete_windows else "antigravity_quota_windows_unverified"
                for bucket in buckets:
                    identifier, kind = bucket["id"], bucket["window"]
                    if kind not in _DURATIONS:
                        group_reason = group_reason or "antigravity_quota_windows_unverified"
                        continue
                    fraction = bucket.get("remainingFraction")
                    if (type(fraction) not in (int, float) or not math.isfinite(fraction)
                            or not 0 <= fraction <= 1):
                        group_reason = group_reason or "antigravity_quota_fraction_unverified"
                        continue
                    raw_reset = bucket.get("resetTime")
                    try:
                        reset = _timestamp(raw_reset)
                        resets_at = reset if reset > 0 else None
                    except (TypeError, ValueError, OverflowError):
                        resets_at = None
                    if resets_at is None:
                        group_reason = group_reason or "antigravity_quota_reset_unverified"
                    group_windows.append(QuotaWindow(
                        identifier, kind, kind, _DURATIONS[kind],
                        used_percent=round((1 - fraction) * 100, 6),
                        resets_at=resets_at,
                    ))
                windows.extend(group_windows)
                if meter is not None:
                    if group_reason is None and len(group_windows) == 2 and all(w.resets_at is not None for w in group_windows):
                        verified_known += 1
                    else:
                        meter_reasons[meter] = group_reason or EVIDENCE_GAPS[1]
                if group_reason is not None:
                    group_issues.append(group_reason)
            for meter in _METER_PREFIXES:
                if meter not in seen_meters:
                    meter_reasons[meter] = "antigravity_quota_windows_unverified"
            self._meter_reasons = meter_reasons
        except (KeyError, TypeError, ValueError, OverflowError):
            return unavailable
        if verified_known == 0:
            return replace(
                unavailable,
                observed_at=observed_at,
                status="unknown",
                windows=tuple(windows),
                reason=group_issues[0] if group_issues else EVIDENCE_GAPS[1],
            )
        return replace(unavailable, observed_at=observed_at, status="observed", windows=tuple(windows), reason=None)

    def classify_terminal(self, event):
        if event.kind == "failed" and event.error_code == "operator_attested_quota" and event.confirmed:
            return Interruption(
                "quota", event.bucket_ids, retry_at=event.retry_at, source="operator_attested", confirmed=True,
            )
        if (
            self.interruption_policy == "structured_auto"
            and event.kind == "failed"
            and event.error_code == STRUCTURED_QUOTA_ERROR_CODE
            and event.confirmed
            and event.coverage_complete
            and event.turn_id
            and event.run_id
        ):
            return Interruption(
                "quota", event.bucket_ids, retry_at=event.retry_at, source="structured_auto", confirmed=True,
            )
        if (
            self.interruption_policy == "structured_auto"
            and event.kind == "failed"
            and event.error_code == STRUCTURED_CREDITS_ERROR_CODE
            and event.confirmed
            and event.coverage_complete
            and event.turn_id
            and event.run_id
        ):
            return Interruption(
                STRUCTURED_CREDITS_ERROR_CODE, event.bucket_ids, source="structured_auto", confirmed=True, resumable=False,
            )
        if event.kind in {"failed", "observed"}:
            diagnostic_code = (
                event.error_code
                if event.error_code in {
                    "antigravity_machine_code_missing",
                    "antigravity_conflicting_error_codes",
                    "antigravity_non_quota_error",
                    "antigravity_terminal_code_mismatch",
                    "antigravity_turn_superseded",
                }
                else EVIDENCE_GAPS[0]
            )
            return Interruption(diagnostic_code, source="cloudcli_observation", resumable=False)
        return None

    def validate_resume(self, session):
        if not (session.settings_verified and isinstance(session.scope, MeterScope) and session.scope.meter in _METER_PREFIXES):
            return Decision("attention", session.settings_reason or EVIDENCE_GAPS[2])
        if session.permission_mode not in _PERMISSION_MODES:
            return Decision("attention", "antigravity_permission_mode_unverified")
        effective = session.effective_options if isinstance(session.effective_options, dict) else {}
        if session.permission_mode == "bypassPermissions":
            if effective.get("skip_permissions") is not True:
                return Decision("attention", "antigravity_bypass_provenance_unverified")
        elif effective.get("skip_permissions") is not None and effective.get("skip_permissions") is not False:
            return Decision("attention", "antigravity_permission_provenance_mismatch")
        return Decision("ready", "antigravity_original_options_confirmed")

    def meter_diagnostics(self, *, freshness=120, now=None):
        return meter_diagnostics_from_snapshot(
            self.snapshot, meter_reasons=self._meter_reasons, freshness=freshness, now=now,
        )

    def verified_meters(self):
        return [meter for meter in _METER_PREFIXES
                if self.read_quota(MeterScope("antigravity", meter)).status == "available"]

    def limited_meters(self):
        return self.meter_diagnostics()["limited_meters"]

    def decide_readiness(self, interruption, snapshot, session, now):
        if interruption.kind != "quota":
            return Decision("attention", interruption.kind)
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


def _session_evidence(client, runtime, session, *, research_wake=False):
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
        provenance = _parse_provenance(selection.get("lastTurnProvenance"))
        if provenance is not None and provenance["sessionId"] == session.app_id:
            result["turn_provenance"] = provenance
    step = result["native_user_step"]
    if step is not None and result["native_active"] is False:
        result["native_model"], created_at = _native_turn(runtime.native_root, session.provider_id, step)
        if research_wake:
            result["native_user_time"] = _timestamp(created_at) if created_at else None
        result["native_turn_error"] = classify_native_turn_error(
            runtime.native_root, session.provider_id, step,
        )
    return result


def inspect_session(client, runtime, app_id):
    session = client.session_state(app_id)
    if session is None or session.provider != "antigravity":
        return {"mapping": "antigravity_app_session_unverified"}
    return _session_evidence(client, runtime, session)


def resume_target(client, runtime, app_id, *, research_wake=False):
    try:
        session = client.session_state(app_id)
        if session is None or session.provider != "antigravity":
            return None
        evidence = _session_evidence(client, runtime, session, research_wake=research_wake)
    except CloudCLIError:
        return None
    step = evidence.get("native_user_step")
    if evidence["mapping"] != "matched" or type(step) is not int:
        reason = evidence["mapping"] if evidence["mapping"] != "matched" else "antigravity_native_step_unverified"
        return replace(session, settings_reason=reason)
    options = evidence.get("stored_options", {})
    model, effort, mode = (options.get(field) for field in ("model", "effort", "permissionMode"))
    meter = _meter_for_model(model) if model and not research_wake else None
    valid_model = bool(model) if research_wake else bool(meter)
    current = replace(
        session,
        latest_turn_id=f"agy:{session.provider_id}:{step}",
        background_active=session.background_active or evidence["native_active"],
        model=model if valid_model else session.model,
        effort=effort if effort in _EFFORTS else session.effort,
        permission_mode=mode if mode in _PERMISSION_MODES else session.permission_mode,
        scope=MeterScope("antigravity", meter) if meter else session.scope,
    )
    if evidence["native_killed"]:
        return replace(current, settings_reason="antigravity_native_session_killed")
    if evidence["native_active"] is not False:
        return replace(current, settings_reason="antigravity_native_session_active")
    if research_wake:
        # A successful web terminal cannot override a native terminal error.
        # The reader ignores earlier errors once a later planner step succeeds.
        error = evidence["native_turn_error"]
        if error == "superseded_by_newer_turn":
            return replace(current, settings_reason="newer_native_turn")
        if error in {"turn_user_step_missing", "turn_error_step_unverified"}:
            return replace(current, settings_reason="antigravity_native_terminal_unverified")
        if error not in {"turn_error_step_missing", "native_conversation_db_unavailable"}:
            return replace(current, settings_reason="antigravity_native_turn_failed")
    if not valid_model or effort not in _EFFORTS or mode not in _PERMISSION_MODES:
        return replace(current, settings_reason=EVIDENCE_GAPS[2])
    native_model = f"{model}-{effort}"
    if evidence.get("native_model") not in {None, native_model}:
        return replace(current, settings_reason="antigravity_native_model_mismatch")
    provenance = evidence.get("turn_provenance")
    if research_wake and (
        not provenance or provenance["nativeId"] != session.provider_id
        or provenance["projectPath"] != session.project_path or provenance["nativeStep"] != step
        or evidence.get("native_model") != native_model
    ):
        return replace(current, settings_reason="antigravity_wake_turn_unverified")
    if mode == "bypassPermissions":
        if (
            provenance is None
            or provenance["nativeId"] != session.provider_id
            or provenance["projectPath"] != session.project_path
            or provenance["nativeStep"] != step
            or provenance["permissionMode"] != "bypassPermissions"
            or provenance["skipPermissions"] is not True
            or provenance["unrestrictedRevoked"] is not False
            or provenance["nativeModel"] not in {None, native_model}
        ):
            return replace(current, settings_reason="antigravity_bypass_provenance_unverified")
        effective_options = {"native_model": native_model, "native_step": step, "skip_permissions": True}
    else:
        if (
            provenance is not None
            and provenance["nativeId"] == session.provider_id
            and provenance["nativeStep"] == step
        ):
            if provenance["nativeModel"] not in {None, native_model}:
                return replace(current, settings_reason="antigravity_native_model_mismatch")
            if provenance["permissionMode"] != mode or provenance["skipPermissions"] is not False:
                return replace(current, settings_reason="antigravity_permission_provenance_mismatch")
        effective_options = {"native_model": native_model, "native_step": step}
    if research_wake:
        effective_options["native_user_time"] = evidence["native_user_time"]
    return replace(
        current, model=model, effort=effort, permission_mode=mode,
        latest_status="completed" if research_wake else "failed",
        scope=None if research_wake else MeterScope("antigravity", meter), settings_verified=True,
        effective_options=effective_options,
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


def _matches_wake_input(text, message):
    # agy can wrap USER_INPUT in a USER_REQUEST block. Never search inside quoted text.
    if text == message or text == f"<USER_REQUEST>{message}</USER_REQUEST>":
        return True
    wrapped = f"<USER_REQUEST>\n{message}\n</USER_REQUEST>"
    if text == wrapped:
        return True
    # The fork's antigravity.test.js also records one trailing metadata block.
    prefix, suffix = wrapped + "\n<ADDITIONAL_METADATA>\n", "\n</ADDITIONAL_METADATA>"
    if not text.startswith(prefix) or not text.endswith(suffix):
        return False
    metadata = text[len(prefix):-len(suffix)]
    return bool(metadata) and not re.search(r"</?(?:USER_REQUEST|ADDITIONAL_METADATA)>", metadata)


def confirm_resume(client, runtime, original, sent_after, message):
    """Confirm the immediate successor by exact input, native model, and executed permission."""
    try:
        current = client.session_state(original.app_id)
        if (current is None or current.provider != original.provider or current.provider_id != original.provider_id
                or current.project_id != original.project_id or current.project_path != original.project_path
                or inspect_native(runtime.native_root, current)["mapping"] != "matched"):
            return None
        research_wake = original.latest_status == "completed"  # quota recovery always starts from a failed turn
        original_step = original.effective_options["native_step"]
        expected = original.effective_options["native_model"]
        anchored = False
        started_at = None
        successor_step = None
        planner_model = None
        for row in _native_entries(runtime.native_root, original.provider_id) or ():
            kind, step = row.get("type"), row.get("step_index")
            if type(step) is not int:
                if research_wake and anchored and kind == "USER_INPUT":
                    return None
                continue
            if research_wake and anchored and kind == "USER_INPUT" and step <= original_step:
                return None
            if kind == "USER_INPUT" and step == original_step:
                anchored = True
            elif kind == "USER_INPUT" and step > original_step:
                if not anchored:
                    return None
                if started_at is None:
                    text = row.get("content")
                    if not isinstance(text, str):
                        return None
                    if research_wake:
                        if not _matches_wake_input(text, message):
                            return None
                    elif message not in text:
                        return None
                    started_at = _timestamp(row["created_at"])
                    if started_at < sent_after - 1:
                        return None
                    successor_step = step
                elif planner_model is None:
                    # A later user input arrived before the resumed turn emitted any planner response.
                    return None
                else:
                    break
            elif kind == "PLANNER_RESPONSE" and started_at is not None and planner_model is None:
                planner_model = row.get("model")
                break
        if started_at is None or planner_model is None:
            return None
        if planner_model != expected:
            return "antigravity_native_model_changed"
        try:
            selection = client._data(
                f"/api/providers/antigravity/sessions/{_segment(original.app_id)}/active-model"
            )
        except CloudCLIError:
            return None
        if isinstance(selection, dict):
            has_provenance_field = "lastTurnProvenance" in selection or "recentTurnProvenance" in selection
            candidates = {}
            last_prov = _parse_provenance(selection.get("lastTurnProvenance"))
            raw_recent = selection.get("recentTurnProvenance")
            recent_list = raw_recent if isinstance(raw_recent, list) else ()
            for item in ([last_prov] if last_prov is not None else []) + [
                parsed for raw_item in recent_list if (parsed := _parse_provenance(raw_item)) is not None
            ]:
                if (
                    item["sessionId"] == original.app_id
                    and item["nativeId"] == original.provider_id
                    and item["projectPath"] == original.project_path
                ):
                    candidates[item["nativeStep"]] = item
            if successor_step in candidates:
                step_prov = candidates[successor_step]
                if research_wake and step_prov["nativeModel"] not in (None, expected):
                    return "antigravity_native_model_changed"
                expected_skip = original.permission_mode == "bypassPermissions"
                if (
                    (original.permission_mode is not None and step_prov["permissionMode"] != original.permission_mode)
                    or step_prov["skipPermissions"] is not expected_skip
                ):
                    return "antigravity_native_permission_changed"
                return started_at
            if original.latest_status == "completed" or original.permission_mode == "bypassPermissions":
                return None
            if has_provenance_field and (not candidates or max(candidates) < successor_step):
                return None
            return started_at
        if original.latest_status == "completed" or original.permission_mode == "bypassPermissions":
            return None
        return started_at
    except (CloudCLIError, AttributeError, KeyError, TypeError, ValueError, OverflowError):
        pass
    return None


def send_resume(client, runtime, public, installation, original, message, timeout, *, verify_wake=None):
    """Send on the fork's explicitly supported strict path after the local claim."""
    request = re.search(r"\[CloudCLIAutoResume:([0-9a-f]{32})\]$", message)
    facts = runtime.inspect(public)
    if not request or facts != installation or facts["status"] != "verified" or not facts.get("strict_resume"):
        return ResumeReceipt("not_sent", "antigravity_strict_resume_unavailable")
    if original.permission_mode not in _PERMISSION_MODES:
        return ResumeReceipt("not_sent", "antigravity_permission_mode_unverified")
    if original.permission_mode == "bypassPermissions":
        if not facts.get("strict_unrestricted_resume"):
            return ResumeReceipt("not_sent", "antigravity_strict_unrestricted_unavailable")
        if not isinstance(original.effective_options, dict) or original.effective_options.get("skip_permissions") is not True:
            return ResumeReceipt("not_sent", "antigravity_bypass_provenance_unverified")
    if not supported_model(client, original):
        return ResumeReceipt("not_sent", "antigravity_model_or_effort_unverified")
    try:
        socket = client._open_socket()
    except (CloudCLIError, OSError, TimeoutError, WebSocketException, ValueError):
        return ResumeReceipt("not_sent", "antigravity_transport_unavailable")
    try:
        if verify_wake is not None:
            # The wake callback checks the normal terminal and persists intent
            # on this open socket. Quota dispatch retains its own failed target.
            if not verify_wake(original):
                return ResumeReceipt("not_sent", "antigravity_wake_changed")
        elif resume_target(client, runtime, original.app_id) != original:
            return ResumeReceipt("not_sent", "antigravity_original_turn_changed")
        options = original.effective_options
        request_id = request[1]
        socket.send(json.dumps({
            "type": "chat.send", "sessionId": original.app_id, "content": message,
            "options": {"model": original.model, "effort": original.effort, "permissionMode": original.permission_mode},
            "strictAntigravityResume": {
                "requestId": request_id, "nativeId": original.provider_id, "projectPath": original.project_path,
                "nativeStep": options["native_step"], "nativeModel": options["native_model"],
                "permissionMode": original.permission_mode,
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
