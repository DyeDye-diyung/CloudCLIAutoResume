"""Read turn evidence from a single, exactly identified Codex rollout."""
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import BinaryIO
from uuid import UUID
import json
import os
import re
import stat

from .base import Session


_MAX_HEADER = 1024 * 1024
_FAST_TAIL = 8 * 1024 * 1024
_MAX_TAIL = 256 * 1024 * 1024
_MAX_LINE = 64 * 1024 * 1024
_OPTION_KEYS = (
    "approval_policy", "approvals_reviewer", "sandbox_policy", "permission_profile",
    "file_system_sandbox_policy",
)
_OTHER_RUNTIME_KEYS = ("realtime_active", "cyber_access_program", "disabled_plugin_ids", "service_tier")
_CODES = {
    "usage_limit_exceeded": "usageLimitExceeded",
    "rate_limit_exceeded": "rateLimitExceeded",
    "session_budget_exceeded": "sessionBudgetExceeded",
    "unauthorized": "unauthorized",
    "http_connection_failed": "httpConnectionFailed",
    "response_stream_disconnected": "responseStreamDisconnected",
}
_RATE_CODES = {"usageLimitExceeded", "rateLimitExceeded"}
_CREDIT_LIMITS = {"workspace_owner_credits_depleted", "workspace_member_credits_depleted"}
_USAGE_LIMIT_REACHED = {
    "rate_limit_reached",
    "workspace_owner_usage_limit_reached",
    "workspace_member_usage_limit_reached",
}
_KNOWN_REACHED_TYPES = _CREDIT_LIMITS | _USAGE_LIMIT_REACHED | {"spend_control_reached"}
_BUCKET = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
OFFICIAL_CODEX_ORIGIN = ("codex_sdk_ts", "exec")
FORK_CODEX_ORIGIN = ("cloudcli", "vscode")


def is_empty_auxiliary_rate_limit(reported: dict) -> bool:
    """True only when a rate_limits frame explicitly carries null windows and no constraints."""
    return (
        ("primary" in reported or "secondary" in reported)
        and reported.get("primary") is None
        and reported.get("secondary") is None
        and reported.get("rate_limit_reached_type") is None
        and reported.get("spend_control_reached") in (None, False)
        and reported.get("individual_limit") is None
    )


@dataclass
class TurnEvidence:
    turn_id: str
    started_at: float
    status: str = "running"
    model: str | None = None
    effort: str | None = None
    finished_at: float | None = None
    effective_options: dict = field(default_factory=dict)
    error_code: str | None = None
    retry_at: float | None = None
    bucket_ids: tuple[str, ...] = ()
    window_ids: tuple[str, ...] = ()
    work_started: bool = False
    meter_bucket: str | None = None
    meter_plan: str | None = None
    settings_issue: str | None = None

    def runtime_issue(self) -> str | None:
        if self.settings_issue:
            return self.settings_issue
        if not self.model:
            return "resume_model_unverified"
        if not self.effort or self.effort == "default":
            return "resume_effort_unverified"
        sandbox = _record(self.sandbox_policy)
        profile = _record(self.permission_profile)
        filesystem = _record(self.file_system_sandbox_policy)
        sandbox_type = _text(sandbox.get("type"))
        if not _text(self.approval_policy) or self.approvals_reviewer != "user" or not sandbox_type:
            return "resume_permissions_unverified"
        if sandbox_type == "workspace-write":
            if (
                self.approval_policy not in {"on-request", "never"}
                or profile.get("type") != "managed" or not _text(profile.get("network"))
                or not _text(_record(profile.get("file_system")).get("type"))
                or not isinstance(self.file_system_sandbox_policy, dict)
                or not _text(filesystem.get("kind"))
                or not isinstance(filesystem.get("entries"), list)
                or not isinstance(sandbox.get("writable_roots", []), list)
                or any(type(sandbox.get(name)) is not bool
                       for name in ("network_access", "exclude_tmpdir_env_var", "exclude_slash_tmp"))
            ):
                return "resume_permissions_unverified"
        elif sandbox_type == "danger-full-access":
            managed_full = (
                profile.get("type") == "managed" and _text(profile.get("network")) is not None
                and _text(_record(profile.get("file_system")).get("type")) is not None
                and isinstance(self.file_system_sandbox_policy, dict)
                and _text(filesystem.get("kind")) is not None
                and isinstance(filesystem.get("entries"), list)
            )
            disabled_full = (
                profile == {"type": "disabled"}
                and self.file_system_sandbox_policy is None
            )
            if (
                self.approval_policy != "never"
                or sandbox != {"type": "danger-full-access"}
                or not (disabled_full or managed_full)
            ):
                return "resume_permissions_unverified"
        else:
            return "resume_permissions_unverified"
        if self.effective_options.get("collaboration_mode") != "default":
            return "resume_collaboration_mode_unverified"
        if (
            self.effective_options.get("realtime_active") is not False
            or self.effective_options.get("cyber_access_program") not in (None, "standard")
            or self.effective_options.get("disabled_plugin_ids") != []
            or self.effective_options.get("service_tier") is not None
        ):
            return "resume_extra_runtime_settings_unverified"
        return None

    @property
    def approval_policy(self) -> object:
        return self.effective_options.get("approval_policy")

    @property
    def approvals_reviewer(self) -> object:
        return self.effective_options.get("approvals_reviewer")

    @property
    def sandbox_policy(self) -> object:
        return self.effective_options.get("sandbox_policy")

    @property
    def permission_profile(self) -> object:
        return self.effective_options.get("permission_profile")

    @property
    def file_system_sandbox_policy(self) -> object:
        return self.effective_options.get("file_system_sandbox_policy")


def _record(value: object) -> dict:
    return value if isinstance(value, dict) else {}


def _text(value: object) -> str | None:
    return value if isinstance(value, str) and value else None


def _timestamp(value: object) -> float:
    parsed = datetime.fromisoformat(value) if isinstance(value, str) else None
    if parsed is None or parsed.tzinfo is None:
        raise ValueError("missing rollout timestamp")
    return parsed.timestamp()


def _matches_user(item: dict, message: str | None) -> bool:
    content = item.get("content")
    if not isinstance(content, list) or len(content) != 1:
        return False
    part = _record(content[0])
    return (message is not None and part.get("type") == "text"
            and part.get("text_elements") in (None, []) and part.get("text") == message)


def _has_work(item: dict) -> bool:
    kind = item.get("type")
    if kind == "AgentMessage":
        content = item.get("content")
        return item.get("delivery") != "async" and isinstance(content, list) and any(
            _record(part).get("type") == "Text"
            and (_text(_record(part).get("text")) or "").strip()
            for part in content
        )
    if kind == "CommandExecution":
        return (item.get("status") in ("completed", "failed")
                and item.get("source") in ("agent", "unified_exec_startup", "unified_exec_interaction")
                and type(item.get("exit_code")) is int)
    return kind == "FileChange" and item.get("status") == "completed"


def _record_terminal(
    turn: TurnEvidence, error: object, effective_limits: dict[str, dict], *,
    billing_reached: bool = False, meter_conflict: bool = False,
) -> None:
    turn.status = "completed" if error is None else "failed"
    code = _record(error).get("codex_error_info")
    if isinstance(code, dict) and len(code) == 1:
        code = next(iter(code))
    turn.error_code = _CODES.get(code, "unknown") if isinstance(code, str) else None
    if turn.error_code not in _RATE_CODES:
        return
    if billing_reached:
        turn.error_code = "billingLimitExceeded"
        return
    if meter_conflict:
        return
    if len(effective_limits) != 1:
        if len(effective_limits) > 1:
            turn.bucket_ids = tuple(sorted(effective_limits))
        return
    bucket, limits = next(iter(effective_limits.items()))
    reached = limits.get("rate_limit_reached_type")
    if (limits.get("spend_control_reached") is True
            or isinstance(reached, str) and reached in _CREDIT_LIMITS | {"spend_control_reached"}):
        turn.error_code = "billingLimitExceeded"
        return
    if not isinstance(bucket, str) or not _BUCKET.fullmatch(bucket):
        return
    if turn.error_code == "rateLimitExceeded":
        if reached != "rate_limit_reached":
            return
    elif reached is not None and reached not in _USAGE_LIMIT_REACHED:
        return
    turn.bucket_ids = (bucket,)
    resets = {}
    for window_id in ("primary", "secondary"):
        window = _record(limits.get(window_id))
        used = window.get("used_percent")
        reset = window.get("resets_at")
        if type(used) in (int, float) and used >= 100:
            resets[window_id] = reset
    turn.window_ids = tuple(resets)
    if resets and all(type(reset) is int and turn.finished_at < reset < 253402300800
                      for reset in resets.values()):
        turn.retry_at = max(resets.values())


def _default_collaboration(value: object, model: str | None, effort: str | None) -> bool:
    mode = _record(value)
    settings = _record(mode.get("settings"))
    return (mode.get("mode") == "default" and settings.get("model") == model
            and settings.get("reasoning_effort") == effort and settings.get("developer_instructions") is None)


def _record_context(turn: TurnEvidence, payload: dict, *, start_collaboration: str | None = None) -> None:
    model = _text(payload.get("model"))
    effort = _text(payload.get("effort"))
    if payload.get("model_provider", "openai") != "openai":
        turn.settings_issue = "resume_provider_mismatch"
    options = {key: payload[key] for key in (*_OPTION_KEYS, *_OTHER_RUNTIME_KEYS) if key in payload}
    # Retain the supported mode, never its instructions. When turn_context omits
    # collaboration_mode, accept default mode only from exact same-turn structured
    # start/applied evidence without conflicts.
    if "collaboration_mode" in payload:
        if start_collaboration != "invalid" and _default_collaboration(payload.get("collaboration_mode"), model, effort):
            options["collaboration_mode"] = "default"
        elif turn.settings_issue is None:
            turn.settings_issue = "resume_collaboration_mode_unverified"
    elif start_collaboration == "default":
        options["collaboration_mode"] = "default"
    if turn.effective_options:
        if (turn.model, turn.effort, turn.effective_options) != (model, effort, options):
            turn.settings_issue = "resume_runtime_settings_conflict"
    else:
        turn.model, turn.effort, turn.effective_options = model, effort, options


def _record_applied(turn: TurnEvidence, session: Session, applied: dict, *, allow_backfill: bool = True) -> None:
    if applied.get("model_provider_id", "openai") != "openai":
        turn.settings_issue = "resume_provider_mismatch"
        return
    values = {
        "cwd": (session.project_path, "resume_project_mismatch"),
        "model": (turn.model, "resume_model_mismatch"),
        "reasoning_effort": (turn.effort, "resume_effort_mismatch"),
        "approval_policy": (turn.approval_policy, "resume_permissions_mismatch"),
        "sandbox_policy": (turn.sandbox_policy, "resume_permissions_mismatch"),
        "permission_profile": (turn.permission_profile, "resume_permissions_mismatch"),
        "approvals_reviewer": (turn.approvals_reviewer, "resume_permissions_mismatch"),
        "disabled_plugin_ids": (turn.effective_options.get("disabled_plugin_ids"), "resume_extra_runtime_settings_mismatch"),
    }
    for key, (expected, reason) in values.items():
        if key in applied and applied[key] != expected:
            turn.settings_issue = reason
            return
    if "cyber_access_program" in applied:
        applied_cyber = applied["cyber_access_program"]
        expected_cyber = turn.effective_options.get("cyber_access_program")
        if applied_cyber not in (None, "standard") or (
            expected_cyber not in (None, "standard") and applied_cyber != expected_cyber
        ):
            turn.settings_issue = "resume_extra_runtime_settings_mismatch"
            return
    if "collaboration_mode" in applied:
        if not _default_collaboration(applied["collaboration_mode"], turn.model, turn.effort):
            turn.settings_issue = "resume_collaboration_mode_mismatch"
            return
        if allow_backfill and "collaboration_mode" not in turn.effective_options and turn.settings_issue is None:
            turn.effective_options["collaboration_mode"] = "default"


class CodexRollout:
    def __init__(self, codex_home: Path):
        self.sessions = Path(codex_home) / "sessions"

    def latest(self, session: Session) -> TurnEvidence | None:
        return self.latest_with_issue(session)[0]

    def latest_with_issue(self, session: Session) -> tuple[TurnEvidence | None, str | None]:
        turns, meta = self._read_with_meta(session, min_turns=1)
        if turns:
            return turns[-1][0], None
        if meta.get("at_ceiling") and meta.get("orphan_turn_event"):
            return None, "rollout_turn_exceeds_scan_limit"
        return None, None

    def terminal_for_run(self, session: Session, started_at: float, observed_at: float) -> TurnEvidence | None:
        """Reject the candidate if the run boundary spans an intervening turn."""
        return self.terminal_for_run_with_issue(session, started_at, observed_at)[0]

    def terminal_for_run_with_issue(
        self, session: Session, started_at: float, observed_at: float,
    ) -> tuple[TurnEvidence | None, str | None]:
        turns, meta = self._read_with_meta(session, min_turns=1, cover_since=started_at)
        candidates = [turn for turn, _ in turns if turn.started_at >= started_at]
        if len(candidates) > 1:
            return None, None
        if meta.get("at_ceiling"):
            first_ts = meta.get("first_ts")
            predecessor_covered = (
                (bool(turns) and turns[0][0].started_at < started_at)
                or (first_ts is not None and first_ts < started_at - 2)
            )
            if not candidates and meta.get("orphan_turn_event"):
                return None, "rollout_turn_exceeds_scan_limit"
            if len(candidates) == 1 and meta.get("orphan_turn_event") and not predecessor_covered:
                return None, "rollout_turn_exceeds_scan_limit"
        if len(candidates) != 1:
            return None, None
        turn = candidates[0]
        if (turn.started_at - started_at <= 120 and turn.finished_at is not None
                and turn.started_at <= turn.finished_at <= observed_at + 2):
            return turn, None
        return None, None

    def creator_matches(
        self,
        session: Session,
        account_id: str,
        user_id: str,
        *,
        cloudcli: bool = False,
        allowed_origins: tuple[tuple[str, str], ...] | None = None,
    ) -> bool:
        if not _text(account_id) or not _text(user_id):
            return False
        origins = allowed_origins if allowed_origins is not None else (
            (OFFICIAL_CODEX_ORIGIN,) if cloudcli else None
        )
        try:
            with self._open(session) as stream:
                meta = self._header(stream, session)
                return (
                    meta.get("creator_account_id") == account_id
                    and meta.get("creator_user_id") == user_id
                    and (
                        origins is None
                        or (
                            meta.get("model_provider") == "openai"
                            and (meta.get("originator"), meta.get("source")) in origins
                        )
                    )
                )
        except (OSError, ValueError, OverflowError, RecursionError):
            return False

    def thread_origin(self, session: Session) -> tuple[str, str] | None:
        try:
            with self._open(session) as stream:
                meta = self._header(stream, session)
                originator = _text(meta.get("originator"))
                source = _text(meta.get("source"))
                if meta.get("model_provider") == "openai" and originator and source:
                    return (originator, source)
        except (OSError, ValueError, OverflowError, RecursionError):
            return None
        return None

    def match_wake_with_issue(
        self, session: Session, previous_turn_id: str, sent_after: float, message: str,
    ) -> tuple[TurnEvidence | None, str | None]:
        """A later input cannot displace the immediate successor of a saved wake."""
        if not message or not previous_turn_id:
            return None, None
        turns, meta = self._read_with_meta(session, message, min_turns=2, anchor=previous_turn_id)
        for index, (previous, _) in enumerate(turns):
            if previous.turn_id != previous_turn_id:
                continue
            if index + 1 < len(turns):
                turn, matches = turns[index + 1]
                if (matches and previous.status == "completed" and previous.finished_at is not None
                        and previous.started_at <= previous.finished_at <= sent_after <= turn.started_at):
                    return turn, None
            return None, None
        return None, "resume_rollout_exceeds_scan_limit" if meta.get("at_ceiling") else None

    def match_resume(
        self, session: Session, previous_turn_id: str, sent_after: float, message: str,
    ) -> TurnEvidence | None:
        return self.match_resume_with_issue(session, previous_turn_id, sent_after, message)[0]

    def match_resume_with_issue(
        self, session: Session, previous_turn_id: str, sent_after: float, message: str,
    ) -> tuple[TurnEvidence | None, str | None]:
        if not message or not previous_turn_id:
            return None, None
        turns, meta = self._read_with_meta(session, message, min_turns=2)
        if len(turns) < 2:
            if meta.get("at_ceiling") and meta.get("orphan_turn_event"):
                if not turns or (len(turns) == 1 and turns[0][1] and turns[0][0].started_at >= sent_after):
                    return None, "resume_rollout_exceeds_scan_limit"
            return None, None
        previous = turns[-2][0]
        turn, matches = turns[-1]
        if (previous.turn_id == previous_turn_id and previous.status in ("completed", "failed")
                and previous.finished_at is not None and previous.finished_at <= sent_after
                and turn.started_at >= sent_after and matches):
            return turn, None
        return None, None

    def _path(self, provider_id: str) -> Path | None:
        thread_id = UUID(provider_id)
        # Current Codex generates v7 IDs. Their timestamp bounds filename lookup to
        # the UUID day and its neighbors, including sessions named in local time.
        if thread_id.version != 7 or str(thread_id) != provider_id:
            return None
        started = datetime.fromtimestamp((thread_id.int >> 80) / 1000, UTC)
        found = None
        for offset in (-1, 0, 1):
            day = started + timedelta(days=offset)
            directory = self.sessions / day.strftime("%Y/%m/%d")
            for match in directory.glob(f"rollout-*-{thread_id}.jsonl"):
                if found is not None:
                    return None
                found = match
        return found

    def _open(self, session: Session) -> BinaryIO:
        if session.provider != "codex" or session.archived is True or not session.provider_id:
            raise ValueError("missing Codex rollout identity")
        path = self._path(session.provider_id)
        if path is None:
            raise ValueError("no unique Codex rollout")
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        return os.fdopen(fd, "rb")

    @staticmethod
    def _header(stream: BinaryIO, session: Session) -> dict:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("rollout is not a regular file")
        header = stream.readline(_MAX_HEADER)
        if not header.endswith(b"\n"):
            raise ValueError("missing complete rollout header")
        row = _record(json.loads(header))
        meta = _record(row.get("payload"))
        if (
            row.get("type") != "session_meta"
            or meta.get("id") != session.provider_id
            or meta.get("cwd") != session.project_path
            or meta.get("parent_thread_id")
            or meta.get("thread_source") not in (None, "user")
            or isinstance(meta.get("source"), dict)
            or meta.get("source") == "subagent"
        ):
            raise ValueError("rollout header identity mismatch")
        return meta

    def _read(self, session: Session, message: str | None = None) -> list[tuple[TurnEvidence, bool]]:
        return self._read_with_meta(session, message, min_turns=1)[0]

    def _read_with_meta(
        self,
        session: Session,
        message: str | None = None,
        *,
        min_turns: int = 1,
        cover_since: float | None = None,
        anchor: str | None = None,
    ) -> tuple[list[tuple[TurnEvidence, bool]], dict]:
        try:
            with self._open(session) as stream:
                fd = stream.fileno()
                info = os.fstat(fd)
                initial_size = info.st_size
                self._header(stream, session)
                head_end = stream.tell()
                ceiling = max(1, _MAX_TAIL)
                window = min(_FAST_TAIL, ceiling)
                while True:
                    start = max(head_end, initial_size - window)
                    truncated = start > head_end
                    stream.seek(start)
                    remaining = initial_size - start
                    if truncated:
                        stream.seek(start - 1)
                        if stream.read(1) != b"\n":
                            skipped = stream.readline(min(remaining, _MAX_LINE))
                            if not skipped.endswith(b"\n") and len(skipped) < remaining:
                                return [], {"corrupt": True}
                            remaining -= len(skipped)
                    turns, meta = self._turns_with_meta(stream, remaining, session, message, truncated=truncated)
                    if os.fstat(fd).st_size != initial_size:
                        return [], {"concurrent_change": True}
                    if meta["corrupt"]:
                        return [], meta
                    need_more = False
                    if truncated and not meta["rolled_back"]:
                        if anchor is not None:
                            need_more = not any(turn.turn_id == anchor for turn, _ in turns)
                        elif len(turns) < min_turns:
                            need_more = True
                        elif cover_since is not None:
                            first_ts = meta["first_ts"]
                            covered = (
                                (bool(turns) and turns[0][0].started_at < cover_since)
                                or (
                                    first_ts is not None
                                    and first_ts < cover_since - 2
                                    and not meta["orphan_turn_event"]
                                )
                            )
                            if not covered:
                                need_more = True
                    if need_more and window < ceiling:
                        window = min(ceiling, max(window * 4, _FAST_TAIL))
                        continue
                    return turns, {
                        **meta,
                        "truncated": truncated,
                        "at_ceiling": truncated and window >= ceiling,
                    }
        except (OSError, ValueError, OverflowError, RecursionError):
            return [], {"corrupt": True}

    @staticmethod
    def _turns(
        stream: BinaryIO, remaining: int, session: Session, message: str | None,
    ) -> list[tuple[TurnEvidence, bool]]:
        turns, meta = CodexRollout._turns_with_meta(stream, remaining, session, message, truncated=False)
        return [] if meta["corrupt"] else turns

    @staticmethod
    def _turns_with_meta(
        stream: BinaryIO, remaining: int, session: Session, message: str | None, *, truncated: bool = False,
    ) -> tuple[list[tuple[TurnEvidence, bool]], dict]:
        turns: list[tuple[TurnEvidence, bool]] = []
        seen_turns: set[str] = set()
        turn = None
        effective_limits: dict[str, dict] = {}
        effective_meters: set[tuple[str | None, str | None]] = set()
        auxiliary_plans: set[str | None] = set()
        billing_reached = False
        meter_conflict = False
        start_collaboration: str | None = None
        pending_applied: list[dict] = []
        candidate = False
        user_count = 0
        orphan_turn_event = False
        rolled_back = False
        first_ts: float | None = None
        while remaining > 0:
            line = stream.readline(min(remaining, _MAX_LINE))
            if not line or not line.endswith(b"\n"):
                return [], {"corrupt": True, "orphan_turn_event": orphan_turn_event, "rolled_back": rolled_back, "first_ts": first_ts}
            remaining -= len(line)
            row = _record(json.loads(line))
            if first_ts is None and isinstance(row.get("timestamp"), str):
                first_ts = _timestamp(row.get("timestamp"))
            payload = _record(row.get("payload"))
            entry = row.get("type")
            if entry not in ("turn_context", "event_msg"):
                continue
            event = payload.get("type") if entry == "event_msg" else "turn_context"
            turn_id = payload.get("turn_id")
            if event in ("task_started", "turn_started"):
                if not _text(turn_id) or turn_id in seen_turns:
                    return [], {"corrupt": True, "orphan_turn_event": orphan_turn_event, "rolled_back": rolled_back, "first_ts": first_ts}
                seen_turns.add(turn_id)
                turn = TurnEvidence(turn_id, _timestamp(row.get("timestamp")))
                if "collaboration_mode_kind" in payload:
                    if payload.get("collaboration_mode_kind") == "default":
                        start_collaboration = "default"
                    else:
                        start_collaboration = "invalid"
                        turn.settings_issue = "resume_collaboration_mode_unverified"
                else:
                    start_collaboration = None
                turns.append((turn, False))
                effective_limits = {}
                effective_meters = set()
                auxiliary_plans = set()
                billing_reached = False
                meter_conflict = False
                pending_applied = []
                candidate = False
                user_count = 0
                continue
            if event == "thread_rolled_back":
                # A rollback invalidates the observed predecessor relationship.
                turns.clear()
                turn = None
                rolled_back = True
                orphan_turn_event = False
                continue
            if turn is None:
                if truncated and not rolled_back:
                    orphan_turn_event = True
                continue
            if event == "thread_settings_applied":
                if payload.get("thread_id") in (None, session.provider_id):
                    applied = _record(payload.get("thread_settings"))
                    same_running_turn = turn.status == "running" and turn_id in (None, turn.turn_id)
                    if turn.model is not None:
                        _record_applied(turn, session, applied, allow_backfill=same_running_turn)
                    elif same_running_turn:
                        pending_applied.append(applied)
                continue
            if turn.status != "running":
                continue
            if event == "model_reroute" and turn_id in (None, turn.turn_id):
                turn.settings_issue = "resume_model_rerouted"
                continue
            if event == "token_count":
                reported = _record(payload.get("rate_limits"))
                if reported and turn_id in (None, turn.turn_id):
                    raw_id = reported.get("limit_id")
                    lid = raw_id if isinstance(raw_id, str) and _BUCKET.fullmatch(raw_id) else None
                    plan = _text(reported.get("plan_type"))
                    reached = reported.get("rate_limit_reached_type")
                    spend = reported.get("spend_control_reached")
                    if (spend is True
                            or isinstance(reached, str) and reached in _CREDIT_LIMITS | {"spend_control_reached"}):
                        billing_reached = True
                    if (lid is None or spend not in (None, False, True)
                            or (reached is not None and (not isinstance(reached, str) or reached not in _KNOWN_REACHED_TYPES))
                            or any(reported.get(w) is not None and not isinstance(reported.get(w), dict)
                                   for w in ("primary", "secondary"))):
                        meter_conflict = True
                    elif is_empty_auxiliary_rate_limit(reported) and lid not in effective_limits:
                        if plan is not None:
                            auxiliary_plans.add(plan)
                    else:
                        effective_limits[lid] = reported
                        effective_meters.add((lid, plan))
                    plans = {item_plan for _, item_plan in effective_meters} | auxiliary_plans
                    if not meter_conflict and len(effective_meters) == 1 and len(plans) == 1:
                        turn.meter_bucket, turn.meter_plan = next(iter(effective_meters))
                    else:
                        turn.meter_bucket = turn.meter_plan = None
                continue
            if event == "turn_aborted" and not turn_id:
                return [], {"corrupt": True, "orphan_turn_event": orphan_turn_event, "rolled_back": rolled_back, "first_ts": first_ts}
            if event in ("user_message", "agent_message") and turn_id not in (None, turn.turn_id):
                continue
            if event == "user_message":
                user_count += 1
                candidate = (user_count == 1 and message is not None
                             and payload.get("kind") in (None, "plain")
                             and payload.get("message") == message)
            elif event == "agent_message" and user_count:
                turn.work_started |= bool((_text(payload.get("message")) or "").strip())
            elif turn_id != turn.turn_id:
                if event == "turn_context" or event in ("task_complete", "turn_complete", "turn_aborted"):
                    return [], {"corrupt": True, "orphan_turn_event": orphan_turn_event, "rolled_back": rolled_back, "first_ts": first_ts}
                continue
            elif event == "turn_context":
                if payload.get("cwd") != session.project_path:
                    return [], {"corrupt": True, "orphan_turn_event": orphan_turn_event, "rolled_back": rolled_back, "first_ts": first_ts}
                _record_context(turn, payload, start_collaboration=start_collaboration)
                if pending_applied and turn.model is not None:
                    for applied in pending_applied:
                        _record_applied(turn, session, applied)
                    pending_applied.clear()
            elif event == "item_completed" and payload.get("thread_id") == session.provider_id:
                item = _record(payload.get("item"))
                if item.get("type") == "UserMessage":
                    user_count += 1
                    candidate = user_count == 1 and _matches_user(item, message)
                elif user_count:
                    turn.work_started |= _has_work(item)
            elif event == "turn_aborted":
                turn.finished_at = _timestamp(row.get("timestamp"))
                turn.status = "cancelled"
            elif event in ("task_complete", "turn_complete"):
                turn.finished_at = _timestamp(row.get("timestamp"))
                _record_terminal(turn, payload.get("error"), effective_limits,
                                 billing_reached=billing_reached, meter_conflict=meter_conflict)
            turns[-1] = (turn, candidate)
        return turns, {
            "corrupt": False,
            "orphan_turn_event": orphan_turn_event,
            "rolled_back": rolled_back,
            "first_ts": first_ts,
        }
