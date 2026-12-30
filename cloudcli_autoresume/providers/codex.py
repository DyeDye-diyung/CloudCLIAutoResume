"""Codex quota observation through an isolated App Server stdio connection."""

from __future__ import annotations

from contextlib import contextmanager
from itertools import islice
import fcntl
import json
import math
import os
from pathlib import Path
import platform
import re
import selectors
import shutil
import signal
import stat
import subprocess
import tempfile
import time
from typing import Callable

from .base import (
    AccountScope,
    Capability,
    Decision,
    Interruption,
    QuotaSnapshot,
    QuotaWindow,
    RunEvent,
    Session,
)

_SOURCE = "codex_app_server"
_AUTH_LIMIT = 128 * 1024
_FRAME_LIMIT = 1024 * 1024
_BUCKET_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_ROLLING_PERIODS = {300: "five_hour", 1440: "daily", 10080: "weekly"}
_SHARED_CODEX_METER = "codex"
_REQUIRED_CODEX_WINDOWS = {("primary", 300), ("secondary", 10080)}
_BILLING_FLAGS = {
    "spend_control_reached",
    "workspace_owner_credits_depleted",
    "workspace_member_credits_depleted",
}
_REACHED_TYPES = _BILLING_FLAGS | {
    "rate_limit_reached",
    "workspace_owner_usage_limit_reached",
    "workspace_member_usage_limit_reached",
}
_EFFORTS = {"minimal", "low", "medium", "high", "xhigh", "max", "ultra", "persistent"}


class _ProbeFailure(Exception):
    def __init__(self, status: str, reason: str):
        super().__init__(reason)
        self.status = status
        self.reason = reason


def _as_object(value: object) -> dict:
    return value if isinstance(value, dict) else {}


def _auth_snapshot(path: Path) -> bytes:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
        with os.fdopen(fd, "rb") as source:
            if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                raise _ProbeFailure("auth_required", "auth_file_unavailable")
            data = source.read(_AUTH_LIMIT + 1)
        if len(data) > _AUTH_LIMIT:
            raise _ProbeFailure("auth_required", "auth_file_invalid")
        auth = _as_object(json.loads(data))
    except FileNotFoundError:
        raise _ProbeFailure("auth_required", "auth_file_unavailable") from None
    except (OSError, ValueError, RecursionError):
        raise _ProbeFailure("auth_required", "auth_file_invalid") from None

    if auth.get("auth_mode") not in (None, "chatgpt"):
        raise _ProbeFailure("unsupported", "chatgpt_auth_required")

    tokens = _as_object(auth.get("tokens"))
    allowed = ("id_token", "access_token", "account_id")
    if not all(isinstance(tokens.get(key), str) and tokens[key] for key in allowed):
        raise _ProbeFailure("auth_required", "auth_file_invalid")

    snapshot = {
        "auth_mode": "chatgpt",
        "tokens": {key: tokens[key] for key in allowed},
    }
    # Current managed auth stores OAuth issuer/client metadata and the login
    # owner alongside the workspace id. Both are used to resolve the account.
    provenance = _as_object(tokens.get("oauth_provenance"))
    if all(isinstance(provenance.get(key), str) for key in ("issuer", "client_id")):
        snapshot["tokens"]["oauth_provenance"] = {key: provenance[key] for key in ("issuer", "client_id")}
    if isinstance(tokens.get("login_owner_id"), str):
        snapshot["tokens"]["login_owner_id"] = tokens["login_owner_id"]
    # The managed-token schema requires this field. An empty value carries no credential.
    snapshot["tokens"]["refresh_token"] = ""
    if isinstance(auth.get("last_refresh"), str):
        snapshot["last_refresh"] = auth["last_refresh"]
    return json.dumps(snapshot).encode()


def _rpc_failure(error: dict) -> _ProbeFailure:
    data = _as_object(error.get("data"))
    code = error.get("code")
    http_status = data.get("httpStatusCode")
    if code == -32601:
        return _ProbeFailure("unsupported", "account_rpc_unavailable")
    if code in (401, 403) or http_status in (401, 403):
        return _ProbeFailure("auth_required", "account_access_denied")
    if code == 429 or http_status == 429:
        return _ProbeFailure("rate_limited", "quota_probe_rate_limited")

    # Older App Servers can wrap the HTTP status in a generic JSON-RPC error.
    # Match a status marker from this RPC only and retain no message text.
    message = error.get("message")
    if isinstance(message, str):
        match = re.search(r"\b(?:status(?: code)?[ :=]+)(401|403|429)\b", message, re.I)
        if match:
            if match[1] == "429":
                return _ProbeFailure("rate_limited", "quota_probe_rate_limited")
            return _ProbeFailure("auth_required", "account_access_denied")
    return _ProbeFailure("unknown", "account_rpc_failed")


class _AccountRPC:
    def __init__(self, process: subprocess.Popen, deadline: float):
        assert process.stdin is not None and process.stdout is not None
        self.input = process.stdin.fileno()
        self.output = process.stdout.fileno()
        self.deadline = deadline
        self.buffer = bytearray()
        self.next_id = 3
        self.last_notice = None
        self.notice_pending = False
        self.last_limits = {}
        os.set_blocking(self.input, False)

    def _remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise _ProbeFailure("timeout", "quota_probe_timeout")
        return remaining

    def _write(self, payload: dict) -> None:
        pending = memoryview(json.dumps(payload).encode() + b"\n")
        with selectors.DefaultSelector() as selector:
            selector.register(self.input, selectors.EVENT_WRITE)
            while pending:
                if not selector.select(self._remaining()):
                    raise _ProbeFailure("timeout", "quota_probe_timeout")
                try:
                    pending = pending[os.write(self.input, pending):]
                except BlockingIOError:
                    continue

    def _frames(self, deadline=None):
        with selectors.DefaultSelector() as selector:
            selector.register(self.output, selectors.EVENT_READ)
            while True:
                remaining = self._remaining() if deadline is None else max(0, deadline - time.monotonic())
                end = self.buffer.find(b"\n")
                if end >= 0:
                    if end > _FRAME_LIMIT:
                        raise _ProbeFailure("unknown", "account_rpc_frame_too_large")
                    data = bytes(self.buffer[:end])
                    del self.buffer[:end + 1]
                    frame = _as_object(json.loads(data))
                    if not frame:
                        raise _ProbeFailure("unknown", "account_rpc_invalid_reply")
                    yield frame
                    continue
                if len(self.buffer) > _FRAME_LIMIT:
                    raise _ProbeFailure("unknown", "account_rpc_frame_too_large")
                if not selector.select(remaining):
                    if deadline is not None:
                        return
                    raise _ProbeFailure("timeout", "quota_probe_timeout")
                chunk = os.read(self.output, 65536)
                if not chunk:
                    raise _ProbeFailure("unknown", "account_rpc_closed")
                self.buffer.extend(chunk)

    def _accept_notification(self, frame: dict) -> bool:
        if "method" not in frame:
            return False
        if "id" in frame:
            if frame["method"] == "account/chatgptAuthTokens/refresh":
                raise _ProbeFailure("auth_required", "account_refresh_required")
            raise _ProbeFailure("unknown", "unexpected_account_rpc_request")
        if frame["method"] == "account/rateLimits/updated":
            payload = _as_object(frame.get("params"))
            if payload != self.last_notice:
                self.last_notice = payload
                self.notice_pending = not self._notice_matches_read()
        return True

    def _notice_matches_read(self) -> bool:
        limits = _as_object(_as_object(self.last_notice).get("rateLimits"))
        meter = limits.get("limitId")
        return isinstance(meter, str) and limits == self.last_limits.get(meter)

    def wait_for_quota_change(self, timeout: float) -> bool:
        if not self.notice_pending:
            for frame in islice(self._frames(time.monotonic() + timeout), 128):
                if not self._accept_notification(frame):
                    raise _ProbeFailure("unknown", "unexpected_account_rpc_reply")
                if self.notice_pending:
                    break
        changed = self.notice_pending
        self.notice_pending = False
        return changed

    def _reply(self, request_id: int) -> dict:
        for frame in self._frames():
            if self._accept_notification(frame):
                continue
            if type(frame.get("id")) is not int or frame["id"] != request_id:
                raise _ProbeFailure("unknown", "account_rpc_id_mismatch")
            if "error" in frame:
                raise _rpc_failure(_as_object(frame["error"]))
            if not isinstance(frame.get("result"), dict):
                raise _ProbeFailure("unknown", "account_rpc_invalid_reply")
            return frame["result"]
        raise _ProbeFailure("unknown", "account_rpc_closed")

    def initialize(self) -> None:
        self._write({
            "id": 1,
            "method": "initialize",
            "params": {
                "clientInfo": {"name": "cloudcli-autoresume", "version": "0.1"},
            },
        })
        self._reply(1)
        self._write({"method": "initialized", "params": {}})
        self._write({
            "id": 2, "method": "account/read", "params": {"refreshToken": False},
        })
        result = self._reply(2)
        account = result.get("account")
        if account is None:
            raise _ProbeFailure("auth_required", "account_unavailable")
        if _as_object(account).get("type") != "chatgpt":
            raise _ProbeFailure("unsupported", "chatgpt_auth_required")

    def read_limits(self, timeout=None) -> dict:
        if timeout is not None:
            self.deadline = time.monotonic() + timeout
        request_id = self.next_id
        self.next_id += 1
        self._write({"id": request_id, "method": "account/rateLimits/read"})
        result = self._reply(request_id)
        main = _as_object(result.get("rateLimits"))
        self.last_limits = _as_object(result.get("rateLimitsByLimitId"))
        if isinstance(main.get("limitId"), str):
            self.last_limits = {**self.last_limits, main["limitId"]: main}
        if self._notice_matches_read():
            self.notice_pending = False
        return result


def _probe_binary(executable: str) -> Path:
    entry = shutil.which(executable)
    if not entry:
        raise _ProbeFailure("unsupported", "codex_executable_unavailable")
    binary = Path(entry).resolve()
    if binary.parts[-4:] != ("@openai", "codex", "bin", "codex.js"):
        return binary
    # The npm JavaScript launcher can spawn a child without passing our auth fd.
    # Resolve its documented optional native package and invoke the binary itself.
    arch = {"x86_64": "x64", "aarch64": "arm64"}.get(platform.machine())
    if arch and platform.system() == "Linux":
        triple = f"{platform.machine()}-unknown-linux-musl"
        relative = Path("vendor", triple, "bin", "codex")
        package = binary.parent.parent
        roots = (
            package / "node_modules" / "@openai" / f"codex-linux-{arch}",
            package.parent / f"codex-linux-{arch}",
            package,
        )
        for root in roots:
            candidate = root / relative
            if candidate.is_file() and os.access(candidate, os.X_OK):
                return candidate
    raise _ProbeFailure("unsupported", "codex_native_binary_unavailable")


@contextmanager
def _open_account_rpc(executable: str, auth_file: Path, timeout: float):
    binary = _probe_binary(executable)
    if not hasattr(os, "memfd_create"):
        raise _ProbeFailure("unsupported", "memory_auth_unavailable")

    deadline = time.monotonic() + timeout
    snapshot = _auth_snapshot(auth_file)
    fd = os.memfd_create("codex-quota-auth", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(os.dup(fd), "wb") as target:
            target.write(snapshot)
        fcntl.fcntl(
            fd, fcntl.F_ADD_SEALS,
            fcntl.F_SEAL_WRITE | fcntl.F_SEAL_GROW | fcntl.F_SEAL_SHRINK | fcntl.F_SEAL_SEAL,
        )
        with tempfile.TemporaryDirectory(prefix="cloudcli-codex-quota-") as root:
            private = Path(root)
            (private / "auth.json").symlink_to(f"/proc/self/fd/{fd}")
            env = {
                "PATH": os.pathsep.join((os.defpath, str(binary.parent))),
                "CODEX_HOME": root,
                "XDG_CONFIG_HOME": str(private / "config"),
                "XDG_DATA_HOME": str(private / "data"),
                "XDG_CACHE_HOME": str(private / "cache"),
                "XDG_STATE_HOME": str(private / "state"),
                "TMPDIR": root,
            }
            with subprocess.Popen(
                [str(binary), "-c", 'cli_auth_credentials_store="file"', "-c", "analytics.enabled=false",
                 "app-server", "--listen", "stdio://"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                cwd=root,
                env=env,
                pass_fds=(fd,),
                start_new_session=True,
            ) as process:
                try:
                    rpc = _AccountRPC(process, deadline)
                    rpc.initialize()
                    yield rpc
                finally:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait()
    finally:
        os.close(fd)


def _run_probe(executable: str, auth_file: Path, timeout: float) -> dict:
    with _open_account_rpc(executable, auth_file, timeout) as rpc:
        return rpc.read_limits()


def _bucket_id(value: object) -> str | None:
    return value if isinstance(value, str) and _BUCKET_ID.fullmatch(value) else None


def _used_percent(value: object) -> float | None:
    if type(value) not in (int, float) or not 0 <= value <= 100:
        return None
    return float(value)


def _positive_int(value: object, maximum: int) -> int | None:
    return value if type(value) is int and 0 < value <= maximum else None


def _is_empty_auxiliary_rpc_bucket(bucket: dict, primary_plan: object) -> bool:
    """True only for an explicit null-window RPC bucket carrying no independent constraints."""
    plan = bucket.get("planType")
    return (
        ("primary" in bucket or "secondary" in bucket)
        and bucket.get("primary") is None
        and bucket.get("secondary") is None
        and bucket.get("rateLimitReachedType") is None
        and bucket.get("spendControlReached") in (None, False)
        and bucket.get("individualLimit") is None
        and (plan is None or primary_plan is None or plan == primary_plan)
    )


def _normalize_windows(response: dict) -> tuple[tuple[QuotaWindow, ...], bool]:
    buckets = {}
    invalid = False
    primary = response.get("rateLimits")
    primary_plan = primary.get("planType") if isinstance(primary, dict) else None
    primary_id = _bucket_id(primary.get("limitId")) if isinstance(primary, dict) else None
    multi = response.get("rateLimitsByLimitId")
    if isinstance(multi, dict):
        for key, item in multi.items():
            if _bucket_id(key) is None or not isinstance(item, dict):
                invalid = True
                continue
            if item.get("limitId") not in (None, key):
                invalid = True
                continue
            if key != primary_id and _is_empty_auxiliary_rpc_bucket(item, primary_plan):
                continue
            buckets[key] = item
    elif multi is not None:
        invalid = True

    if isinstance(primary, dict):
        if primary_id is None:
            invalid = True
        elif primary_id not in buckets:
            buckets[primary_id] = primary
        elif any(primary.get(key) != buckets[primary_id].get(key) for key in (
            "primary", "secondary", "rateLimitReachedType", "spendControlReached",
        )):
            invalid = True
    elif primary is not None:
        invalid = True

    windows = []
    for bucket_id, bucket in buckets.items():
        reached_type = bucket.get("rateLimitReachedType")
        if bucket.get("spendControlReached") is True:
            reached_type = "spend_control_reached"
        elif reached_type is not None and (
            not isinstance(reached_type, str) or reached_type not in _REACHED_TYPES
        ):
            reached_type = "unknown"
        has_window = False
        for window_id in ("primary", "secondary"):
            raw = bucket.get(window_id)
            if raw is None:
                continue
            if not isinstance(raw, dict):
                invalid = True
                continue
            has_window = True
            duration = _positive_int(raw.get("windowDurationMins"), 10**8)
            resets_at = _positive_int(raw.get("resetsAt"), 253402300799)
            used_percent = _used_percent(raw.get("usedPercent"))
            if duration is None or used_percent is None:
                invalid = True
            windows.append(QuotaWindow(
                bucket_id=bucket_id,
                window_id=window_id,
                kind=_ROLLING_PERIODS.get(duration, "rolling"),
                duration_minutes=duration,
                used_percent=used_percent,
                resets_at=resets_at,
                reached_type=reached_type,
            ))
        if not has_window:
            invalid = True
    return tuple(windows), invalid


class CodexAdapter:
    def __init__(
        self,
        executable: str = "codex",
        auth_file: Path | None = None,
        timeout: float = 8,
        freshness: float = 120,
        clock: Callable[[], float] = time.time,
        probe: Callable[[AccountScope | None], QuotaSnapshot] | None = None,
        binding=None,
        watch_retry: float = 60,
    ):
        if not math.isfinite(timeout) or timeout <= 0:
            raise ValueError("timeout must be finite and positive")
        if not math.isfinite(freshness) or freshness <= 0:
            raise ValueError("freshness must be finite and positive")
        codex_home = os.environ.get("CODEX_HOME")
        self.executable = executable
        self.auth_file = Path(auth_file).expanduser() if auth_file is not None else (
            Path(codex_home) if codex_home else Path.home() / ".codex"
        ) / "auth.json"
        self.timeout = timeout
        self.freshness = freshness
        self.clock = clock
        self.probe = probe
        self.binding = binding
        self.watch_retry = watch_retry
        self._watch_enabled = False
        self._watch_context = None
        self._watch_rpc = None
        self._watch_auth_version = None
        self._watch_retry_at = 0.0

    def watch_quota(self, enabled: bool) -> None:
        self._watch_enabled = enabled
        if not enabled:
            self._close_watch()
            self._watch_retry_at = 0

    def _close_watch(self) -> None:
        if self._watch_context is not None:
            self._watch_context.__exit__(None, None, None)
            self._watch_context = self._watch_rpc = None

    def _watch_failed(self) -> None:
        self._close_watch()
        self._watch_retry_at = time.monotonic() + self.watch_retry

    def _live_rpc(self):
        if not self._watch_enabled or self.probe is not None or time.monotonic() < self._watch_retry_at:
            return None
        # Reopen on credential rotation; the child holds only an in-memory
        # copy of the access credential and has no refresh token.
        try:
            info = self.auth_file.stat()
        except FileNotFoundError:
            raise _ProbeFailure("auth_required", "auth_file_unavailable") from None
        version = (info.st_dev, info.st_ino, info.st_ctime_ns)
        if self._watch_rpc is None or version != self._watch_auth_version:
            self._close_watch()
            connection = _open_account_rpc(self.executable, self.auth_file, self.timeout)
            self._watch_rpc = connection.__enter__()
            self._watch_context = connection
            self._watch_auth_version = version
        return self._watch_rpc

    def wait_for_quota_change(self, timeout: float, stop) -> bool:
        deadline = time.monotonic() + timeout
        if self._watch_enabled and not stop.is_set():
            try:
                rpc = self._live_rpc()
                if rpc is not None:
                    return rpc.wait_for_quota_change(max(0, deadline - time.monotonic()))
            except (_ProbeFailure, OSError, ValueError, RecursionError):
                self._watch_failed()
        stop.wait(max(0, deadline - time.monotonic()))
        return False

    def _read_limits(self) -> dict:
        try:
            rpc = self._live_rpc()
            if rpc is not None:
                return rpc.read_limits(self.timeout)
        except (_ProbeFailure, OSError, ValueError, RecursionError):
            self._watch_failed()
            raise
        return _run_probe(self.executable, self.auth_file, self.timeout)

    def capabilities(self) -> Capability:
        return Capability(
            provider="codex", status="available", quota_read=True,
            structured_terminal=True,
            notes=("chatgpt_quota", "runtime_scope_unverified", "cloudcli_terminal_unverified"),
        )

    def read_quota(self, scope: AccountScope | None = None) -> QuotaSnapshot:
        if scope is not None and (scope.provider != "codex" or scope.meter != "chatgpt" or not scope.account_ref):
            return QuotaSnapshot(
                "codex", None, self.clock(), "unsupported", source=_SOURCE,
                reason="quota_scope_unsupported",
            )
        if self.probe is not None:
            return self.probe(scope)
        try:
            result = self._read_limits()
            actual_scope = self.binding.check_quota(result) if scope is not None and self.binding is not None else None
            windows, invalid = _normalize_windows(result)
            reason = None
            if invalid or not windows:
                reason = "quota_data_incomplete"
            elif result.get("ordinaryUsageAllowed") is False:
                reason = "ordinary_usage_denied"
            elif result.get("ordinaryUsageAllowed") is not True:
                reason = "ordinary_usage_unverified"
            return QuotaSnapshot(
                "codex", actual_scope, self.clock(),
                "available" if windows and not invalid else "unknown", windows,
                _SOURCE, reason,
            )
        except _ProbeFailure as exc:
            status, reason = exc.status, exc.reason
        except (OSError, ValueError, RecursionError):
            status, reason = "unknown", "quota_probe_failed"
        return QuotaSnapshot("codex", None, self.clock(), status, source=_SOURCE, reason=reason)

    def classify_terminal(self, event: RunEvent) -> Interruption | None:
        if event.session.provider != "codex" or event.kind != "failed":
            return None
        strong = bool(
            event.confirmed and event.coverage_complete and event.run_id and event.turn_id
            and event.session.provider_id
            and event.session.latest_turn_id in (None, event.turn_id)
        )
        source = "provider_terminal" if strong else "cloudcli_observation"
        buckets = tuple(bucket for bucket in event.bucket_ids if _bucket_id(bucket))
        code = event.error_code
        retry_at = event.retry_at
        retry_verified = type(retry_at) in (int, float) and 0 < retry_at < 253402300800
        if code == "usageLimitExceeded":
            return Interruption("rolling_usage", buckets, retry_at if retry_verified else None,
                                source, confirmed=strong)
        if code == "rateLimitExceeded":
            return Interruption(
                "temporary_rate_limit", buckets, retry_at if retry_verified else None,
                source, strong and retry_verified,
            )
        if code in ("401", "403", "unauthorized"):
            return Interruption("authentication", source=source, confirmed=strong, resumable=False)
        if code in ("insufficientQuota", "billingLimitExceeded", "creditsExhausted"):
            return Interruption("billing", source=source, confirmed=strong, resumable=False)
        if code in ("httpConnectionFailed", "responseStreamDisconnected", "networkError"):
            return Interruption("network", source=source, confirmed=strong, resumable=False)
        if code == "rollout_turn_exceeds_scan_limit":
            return Interruption("rollout_turn_exceeds_scan_limit", source="provider_terminal", resumable=False)
        return Interruption("unknown", source="cloudcli_observation")

    def decide_readiness(
        self, interruption: Interruption, snapshot: QuotaSnapshot, session: Session, now: float,
    ) -> Decision:
        if not interruption.confirmed:
            return Decision("unknown", "terminal_evidence_unverified")
        if interruption.kind in ("authentication", "billing"):
            return Decision("attention", interruption.kind)
        temporary = interruption.kind == "temporary_rate_limit"
        if interruption.kind != "rolling_usage" and not (temporary and interruption.retry_at is not None):
            return Decision("unknown", "quota_interruption_unverified")
        if any(bucket != _SHARED_CODEX_METER for bucket in interruption.bucket_ids):
            return Decision("attention", "quota_interruption_scope_unverified")
        if temporary and now < interruption.retry_at:
            return Decision("wait", "rate_limit_retry_pending", interruption.retry_at)

        return self.quota_readiness(snapshot, session, now, retry_at=interruption.retry_at if temporary else None)

    def quota_readiness(self, snapshot, session, now, *, retry_at=None) -> Decision:
        """Evaluate the shared meter independently of any interruption."""
        if (session.scope is None or not session.scope.account_ref or session.scope.meter != "chatgpt"
                or session.provider != "codex" or session.scope.provider != "codex"
                or snapshot.provider != "codex" or snapshot.scope != session.scope):
            return Decision("unknown", "quota_scope_unverified")
        if snapshot.status == "auth_required":
            return Decision("attention", "quota_authentication_required")
        if snapshot.status != "available":
            return Decision("unknown", "quota_snapshot_unavailable")
        if not -1 <= now - snapshot.observed_at <= self.freshness:
            return Decision("unknown", "quota_snapshot_stale")
        if retry_at is not None and snapshot.observed_at < retry_at:
            return Decision("unknown", "quota_snapshot_precedes_retry")

        # A distinct server-reported meter has no verified relationship to this
        # subscription. The account's shared meter is never filtered by model.
        windows = snapshot.windows
        if any(w.bucket_id != _SHARED_CODEX_METER or w.applies_to for w in windows):
            return Decision("unknown", "quota_meter_unverified")
        keys = {w.window_id for w in windows}
        if len(keys) != len(windows):
            return Decision("unknown", "quota_windows_ambiguous")
        if not _REQUIRED_CODEX_WINDOWS <= {(w.window_id, w.duration_minutes) for w in windows}:
            return Decision("unknown", "quota_windows_incomplete")
        if any(
            w.used_percent is None or not 0 <= w.used_percent <= 100
            or w.duration_minutes is None or w.duration_minutes <= 0
            for w in windows
        ):
            return Decision("unknown", "quota_windows_incomplete")

        if any(w.reached_type in _BILLING_FLAGS for w in windows):
            return Decision("attention", "quota_billing_limit")
        if any(w.reached_type == "unknown" for w in windows):
            return Decision("unknown", "quota_reached_type_unverified")
        # The wire response reports reached type at meter level. Attribute it
        # to the full windows when identifiable, so a clear weekly window does
        # not postpone checking a blocked 5-hour window by several days.
        full = tuple(w for w in windows if w.used_percent >= 100)
        blocked = full or tuple(w for w in windows if w.reached_type is not None)
        if blocked:
            reset_known = all(w.resets_at is not None and w.resets_at > now for w in blocked)
            select = max if full else min
            reset_at = select(w.resets_at for w in blocked) if reset_known else None
            return Decision("wait", "quota_window_blocked", reset_at, blocked)
        if any(w.resets_at is None or not w.resets_at > now for w in windows):
            return Decision("unknown", "quota_window_reset_unverified")
        if snapshot.reason in ("ordinary_usage_denied", "ordinary_usage_unverified"):
            return Decision("unknown", snapshot.reason)
        return Decision("ready", "quota_available")

    def validate_resume(self, session: Session) -> Decision:
        if session.provider != "codex" or not session.app_id or not session.provider_id:
            return Decision("attention", "exact_session_unverified")
        policies = {
            "default": ("workspace-write", "on-request"),
            "acceptEdits": ("workspace-write", "never"),
            "bypassPermissions": ("danger-full-access", "never"),
        }
        if not session.settings_verified:
            return Decision("attention", session.settings_reason or "effective_settings_unverified")
        if not session.model:
            return Decision("attention", "original_model_unverified")
        if session.effort not in _EFFORTS:
            return Decision("attention", "original_effort_unverified")
        if session.permission_mode not in policies:
            return Decision("attention", "permission_mode_unsupported")
        sandbox, approval = policies[session.permission_mode]
        effective = session.effective_options or {}
        if "sandbox_policy" in effective:
            native_sandbox = _as_object(effective["sandbox_policy"])
            profile = _as_object(effective.get("permission_profile"))
            profile_kind = profile.get("kind", profile.get("type"))
            if session.permission_mode == "bypassPermissions":
                matches = (
                    native_sandbox == {"type": "danger-full-access"}
                    and effective.get("approval_policy") == approval
                    and effective.get("approvals_reviewer") == "user"
                    and (
                        (profile == {"type": "disabled"} and effective.get("file_system_sandbox_policy") is None)
                        or (profile_kind == "managed" and isinstance(effective.get("file_system_sandbox_policy"), dict))
                    )
                )
            else:
                matches = (
                    native_sandbox.get("type") == sandbox
                    and effective.get("approval_policy") == approval
                    and profile_kind == "managed"
                    and isinstance(effective.get("file_system_sandbox_policy"), dict)
                    and effective.get("approvals_reviewer") == "user"
                )
        else:
            matches = effective == {"sandbox_mode": sandbox, "approval_policy": approval}
        if not matches:
            return Decision("attention", "effective_settings_unverified")
        return Decision("ready", "exact_settings_supported")
