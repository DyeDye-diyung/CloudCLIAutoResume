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
_MAX_TAIL = 8 * 1024 * 1024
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
_BUCKET = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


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
        if (
            not _text(self.approval_policy)
            or self.approvals_reviewer != "user"
            or profile.get("type") != "managed" or not _text(profile.get("network"))
            or not _text(_record(profile.get("file_system")).get("type"))
            or not _text(sandbox.get("type")) or not _text(filesystem.get("kind"))
            or not isinstance(filesystem.get("entries"), list)
        ):
            return "resume_permissions_unverified"
        if sandbox["type"] == "workspace-write" and (
            not isinstance(sandbox.get("writable_roots"), list)
            or any(type(sandbox.get(name)) is not bool
                   for name in ("network_access", "exclude_tmpdir_env_var", "exclude_slash_tmp"))
        ):
            return "resume_permissions_unverified"
        if self.effective_options.get("collaboration_mode") != "default":
            return "resume_collaboration_mode_unverified"
        if (
            self.effective_options.get("realtime_active") is not False
            or self.effective_options.get("cyber_access_program") != "standard"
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


def _record_terminal(turn: TurnEvidence, error: object, limits: dict) -> None:
    turn.status = "completed" if error is None else "failed"
    code = _record(error).get("codex_error_info")
    if isinstance(code, dict) and len(code) == 1:
        code = next(iter(code))
    turn.error_code = _CODES.get(code, "unknown") if isinstance(code, str) else None
    if turn.error_code not in _RATE_CODES:
        return
    reached = limits.get("rate_limit_reached_type")
    if (limits.get("spend_control_reached") is True
            or isinstance(reached, str) and reached in _CREDIT_LIMITS):
        turn.error_code = "billingLimitExceeded"
        return
    bucket = limits.get("limit_id")
    if (reached != "rate_limit_reached" or not isinstance(bucket, str)
            or not _BUCKET.fullmatch(bucket)):
        return
    turn.bucket_ids = (bucket,)
    resets = {}
    for window_id in ("primary", "secondary"):
        window = _record(limits.get(window_id))
        used = window.get("used_percent")
        reset = window.get("resets_at")
        if type(used) in (int, float) and used == 100:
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


def _record_context(turn: TurnEvidence, payload: dict) -> None:
    model = _text(payload.get("model"))
    effort = _text(payload.get("effort"))
    if payload.get("model_provider", "openai") != "openai":
        turn.settings_issue = "resume_provider_mismatch"
    options = {key: payload[key] for key in (*_OPTION_KEYS, *_OTHER_RUNTIME_KEYS) if key in payload}
    # Retain the supported mode, never its instructions.
    if _default_collaboration(payload.get("collaboration_mode"), model, effort):
        options["collaboration_mode"] = "default"
    if turn.effective_options:
        if (turn.model, turn.effort, turn.effective_options) != (model, effort, options):
            turn.settings_issue = "resume_runtime_settings_conflict"
    else:
        turn.model, turn.effort, turn.effective_options = model, effort, options


def _record_applied(turn: TurnEvidence, session: Session, applied: dict) -> None:
    if applied.get("model_provider_id", "openai") != "openai":
        turn.settings_issue = "resume_provider_mismatch"
        return
    values = {
        "cwd": (session.project_path, "resume_project_mismatch"),
        "model": (turn.model, "resume_model_mismatch"),
        "reasoning_effort": (turn.effort, "resume_effort_mismatch"),
        "approval_policy": (turn.approval_policy, "resume_permissions_mismatch"),
        "permission_profile": (turn.permission_profile, "resume_permissions_mismatch"),
        "approvals_reviewer": (turn.approvals_reviewer, "resume_permissions_mismatch"),
        "disabled_plugin_ids": (turn.effective_options.get("disabled_plugin_ids"), "resume_extra_runtime_settings_mismatch"),
    }
    for key, (expected, reason) in values.items():
        if key in applied and applied[key] != expected:
            turn.settings_issue = reason
            return
    if "collaboration_mode" in applied and not _default_collaboration(
        applied["collaboration_mode"], turn.model, turn.effort,
    ):
        turn.settings_issue = "resume_collaboration_mode_mismatch"


class CodexRollout:
    def __init__(self, codex_home: Path):
        self.sessions = Path(codex_home) / "sessions"

    def latest(self, session: Session) -> TurnEvidence | None:
        turns = self._read(session)
        return turns[-1][0] if turns else None

    def terminal_for_run(self, session: Session, started_at: float, observed_at: float) -> TurnEvidence | None:
        """Reject the candidate if the run boundary spans an intervening turn."""
        candidates = [turn for turn, _ in self._read(session) if turn.started_at >= started_at]
        if len(candidates) != 1:
            return None
        turn = candidates[0]
        if (turn.started_at - started_at <= 120 and turn.finished_at is not None
                and turn.started_at <= turn.finished_at <= observed_at + 2):
            return turn
        return None

    def creator_matches(
        self, session: Session, account_id: str, user_id: str, *, cloudcli: bool = False,
    ) -> bool:
        if not _text(account_id) or not _text(user_id):
            return False
        try:
            with self._open(session) as stream:
                meta = self._header(stream, session)
                return (meta.get("creator_account_id") == account_id and meta.get("creator_user_id") == user_id
                        and (not cloudcli or (meta.get("model_provider") == "openai"
                                             and meta.get("originator") == "codex_sdk_ts"
                                             and meta.get("source") == "exec")))
        except (OSError, ValueError, OverflowError, RecursionError):
            return False

    def match_resume(
        self, session: Session, previous_turn_id: str, sent_after: float, message: str,
    ) -> TurnEvidence | None:
        if not message or not previous_turn_id:
            return None
        turns = self._read(session, message)
        if len(turns) < 2:
            return None
        previous = turns[-2][0]
        turn, matches = turns[-1]
        if (previous.turn_id == previous_turn_id and previous.status in ("completed", "failed")
                and previous.finished_at is not None and previous.finished_at <= sent_after
                and turn.started_at >= sent_after and matches):
            return turn
        return None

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
        if (row.get("type") != "session_meta" or meta.get("id") != session.provider_id
                or meta.get("cwd") != session.project_path or meta.get("parent_thread_id")):
            raise ValueError("rollout header identity mismatch")
        return meta

    def _read(self, session: Session, message: str | None = None) -> list[tuple[TurnEvidence, bool]]:
        try:
            with self._open(session) as stream:
                fd = stream.fileno()
                info = os.fstat(fd)
                self._header(stream, session)
                head_end = stream.tell()
                start = max(head_end, info.st_size - _MAX_TAIL)
                stream.seek(start)
                remaining = info.st_size - start
                if start > head_end:
                    stream.seek(start - 1)
                    if stream.read(1) != b"\n":
                        remaining -= len(stream.readline(remaining))
                turns = self._turns(stream, remaining, session, message)
                if os.fstat(fd).st_size != info.st_size:
                    return []
                return turns
        except (OSError, ValueError, OverflowError, RecursionError):
            return []

    @staticmethod
    def _turns(
        stream: BinaryIO, remaining: int, session: Session, message: str | None,
    ) -> list[tuple[TurnEvidence, bool]]:
        turns: list[tuple[TurnEvidence, bool]] = []
        seen_turns: set[str] = set()
        turn = None
        limits = {}
        meters = set()
        candidate = False
        user_count = 0
        while remaining > 0:
            line = stream.readline(remaining)
            if not line.endswith(b"\n"):
                return []
            remaining -= len(line)
            row = _record(json.loads(line))
            payload = _record(row.get("payload"))
            entry = row.get("type")
            if entry not in ("turn_context", "event_msg"):
                continue
            event = payload.get("type") if entry == "event_msg" else "turn_context"
            turn_id = payload.get("turn_id")
            if event in ("task_started", "turn_started"):
                if not _text(turn_id) or turn_id in seen_turns:
                    return []
                seen_turns.add(turn_id)
                turn = TurnEvidence(turn_id, _timestamp(row.get("timestamp")))
                turns.append((turn, False))
                limits = {}
                meters = set()
                candidate = False
                user_count = 0
                continue
            if event == "thread_rolled_back":
                # A rollback invalidates the observed predecessor relationship.
                turns.clear()
                turn = None
                continue
            if turn is None:
                continue
            if event == "thread_settings_applied":
                if turn.model is not None and payload.get("thread_id") in (None, session.provider_id):
                    _record_applied(turn, session, _record(payload.get("thread_settings")))
                continue
            if turn.status != "running":
                continue
            if event == "model_reroute" and turn_id in (None, turn.turn_id):
                turn.settings_issue = "resume_model_rerouted"
                continue
            if event == "token_count":
                reported = _record(payload.get("rate_limits"))
                if reported and turn_id in (None, turn.turn_id):
                    limits = reported
                    meters.add((_text(reported.get("limit_id")), _text(reported.get("plan_type"))))
                    if len(meters) == 1:
                        turn.meter_bucket, turn.meter_plan = next(iter(meters))
                    else:
                        turn.meter_bucket = turn.meter_plan = None
                continue
            if event == "turn_aborted" and not turn_id:
                return []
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
                    return []
                continue
            elif event == "turn_context":
                if payload.get("cwd") != session.project_path:
                    return []
                _record_context(turn, payload)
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
                _record_terminal(turn, payload.get("error"), limits)
            turns[-1] = (turn, candidate)
        return turns
