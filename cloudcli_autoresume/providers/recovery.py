"""Correlate the CloudCLI run registry with bounded Codex rollout evidence."""
from dataclasses import replace
from pathlib import Path
import time

from ..cloudcli import CloudCLIError, _RESUME_PERMISSIONS
from .rollout import CodexRollout, OFFICIAL_CODEX_ORIGIN


def _normalize_effective_options(options: dict | None) -> dict | None:
    if not isinstance(options, dict):
        return options
    normalized = dict(options)
    if normalized.get("cyber_access_program") in (None, "standard"):
        normalized.pop("cyber_access_program", None)
    return normalized


class CodexRecovery:
    def __init__(
        self,
        client,
        auth_file: Path,
        binding,
        clock=time.time,
        *,
        allowed_origins: tuple[tuple[str, str], ...] = (OFFICIAL_CODEX_ORIGIN,),
        peer_origins_provider=None,
        session_guard=None,
    ):
        self.client = client
        self.binding = binding
        self.clock = clock
        self.rollout = CodexRollout(auth_file.parent)
        self.allowed_origins = tuple(allowed_origins)
        self.peer_origins_provider = peer_origins_provider
        self.session_guard = session_guard
        self.awaiting_terminal = {}

    def session(self, app_id):
        try:
            session = self.client.session_state(app_id)
        except CloudCLIError:
            return None
        if not session or session.provider != "codex":
            return session
        if self.session_guard is not None:
            guard_issue = self.session_guard(session)
            if guard_issue:
                return replace(session, settings_verified=False, settings_reason=guard_issue)
        if hasattr(self.rollout, "latest_with_issue"):
            turn, scan_issue = self.rollout.latest_with_issue(session)
        else:
            turn, scan_issue = self.rollout.latest(session), None
        if turn:
            return self._session_with_turn(session, turn)
        if scan_issue:
            return replace(session, settings_verified=False, settings_reason=scan_issue)
        return session

    def _session_with_turn(self, session, turn):
        return self.turn_settings(session, turn, scope=self._scope(session, turn))

    @staticmethod
    def turn_settings(session, turn, *, scope=None):
        """Map native execution settings without consulting subscription data."""
        policy = turn.sandbox_policy
        observed_mode = next((
            mode for mode, proof in _RESUME_PERMISSIONS.items()
            if isinstance(policy, dict) and proof == (policy.get("type"), turn.approval_policy)
        ), None)
        reason = turn.runtime_issue()
        if reason is None:
            if session.model != turn.model:
                reason = "resume_model_selection_changed"
            elif session.effort != turn.effort:
                reason = "resume_effort_selection_changed"
            elif observed_mode is None or session.permission_mode != observed_mode:
                reason = "resume_permission_selection_unverified"
        return replace(
            session, latest_turn_id=turn.turn_id, latest_status=turn.status,
            model=turn.model, effort=turn.effort, permission_mode=observed_mode, scope=scope,
            effective_options=turn.effective_options or None,
            settings_verified=reason is None, settings_reason=reason,
        )

    def _effective_origins(self) -> tuple[tuple[str, str], ...]:
        extra = ()
        if self.peer_origins_provider is not None:
            try:
                extra = tuple(self.peer_origins_provider() or ())
            except Exception:
                extra = ()
        return tuple(dict.fromkeys((*self.allowed_origins, *extra)))

    def _creator_matches(self, session, account: str, user: str) -> bool:
        origins = self._effective_origins()
        try:
            return self.rollout.creator_matches(
                session, account, user, cloudcli=True, allowed_origins=origins,
            )
        except TypeError:
            return self.rollout.creator_matches(session, account, user, cloudcli=True)

    def created_on_peer(self, session) -> bool:
        if not hasattr(self.rollout, "thread_origin"):
            return False
        origin = self.rollout.thread_origin(session)
        return origin is not None and origin not in self.allowed_origins

    def created_on_self(self, session) -> bool:
        if not hasattr(self.rollout, "thread_origin"):
            return False
        origin = self.rollout.thread_origin(session)
        return origin is not None and origin in self.allowed_origins

    def _scope(self, session, turn):
        return self.binding.check(
            turn.model, project_path=session.project_path, turn_started_at=turn.started_at,
            creator_matches=lambda account, user: self._creator_matches(session, account, user),
            reported_bucket=turn.meter_bucket, reported_plan=turn.meter_plan,
        )

    def verify_turn(self, original):
        if self.session_guard is not None and self.session_guard(original):
            return False
        turn = self.rollout.latest(original)
        if (not turn or turn.turn_id != original.latest_turn_id or turn.status != "failed"
                or turn.runtime_issue() is not None
                or (turn.model, turn.effort, _normalize_effective_options(turn.effective_options)) !=
                   (original.model, original.effort, _normalize_effective_options(original.effective_options))):
            return False
        scope = self._scope(original, turn)
        return scope is not None and scope == original.scope

    def enrich(self, batch):
        events = list(batch.events)
        now = self.clock()
        for event in batch.events:
            app_id = event.session.app_id
            if event.session.provider != "codex" or not event.run_id:
                continue
            if event.kind in {"started", "completed", "cancelled", "approval"}:
                self.awaiting_terminal.pop(app_id, None)
            elif event.kind in {"failed", "observed"}:
                self.awaiting_terminal[app_id] = event
        for app_id, event in list(self.awaiting_terminal.items()):
            if now - event.observed_at > 30:
                del self.awaiting_terminal[app_id]
                continue
            try:
                native = self.client.session_state(app_id)
            except CloudCLIError:
                continue
            if not native or native.running is not False or native.background_active is not False:
                continue
            if self.session_guard is not None and self.session_guard(native):
                del self.awaiting_terminal[app_id]
                continue
            if type(event.started_at) in (int, float) and event.started_at > 0:
                run_at = float(event.started_at)
            else:
                try:
                    prefix, started = event.run_id.split(":", 1)
                    if prefix != "cloudcli":
                        raise ValueError("unexpected run_id prefix")
                    run_at = int(started) / 1000
                except (ValueError, AttributeError):
                    del self.awaiting_terminal[app_id]
                    continue
            if native.provider_id is None:
                continue
            if (
                native.archived is not False
                or native.app_id != app_id or native.provider != event.session.provider
                or (event.session.provider_id is not None and native.provider_id != event.session.provider_id)
                or native.project_id != event.session.project_id
                or native.project_path != event.session.project_path
            ):
                del self.awaiting_terminal[app_id]
                continue
            if hasattr(self.rollout, "terminal_for_run_with_issue"):
                turn, scan_issue = self.rollout.terminal_for_run_with_issue(native, run_at, event.observed_at)
            else:
                turn, scan_issue = self.rollout.terminal_for_run(native, run_at, event.observed_at), None
            if not turn:
                if scan_issue:
                    del self.awaiting_terminal[app_id]
                    baseline = batch.cursors.get("baseline_ms", 0) / 1000
                    if baseline < event.observed_at:
                        updated_event = replace(
                            event,
                            session=replace(native, settings_verified=False, settings_reason=scan_issue),
                            kind="failed",
                            coverage_complete=True,
                            error_code=scan_issue,
                            confirmed=False,
                        )
                        replaced = False
                        for idx, item in enumerate(events):
                            if (
                                item.session.app_id == app_id
                                and item.run_id == event.run_id
                                and not item.confirmed
                            ):
                                events[idx] = updated_event
                                replaced = True
                        if not replaced:
                            events.append(updated_event)
                continue
            del self.awaiting_terminal[app_id]
            baseline = batch.cursors.get("baseline_ms", 0) / 1000
            if turn.status != "failed" or not turn.error_code or not baseline < turn.finished_at:
                continue
            enriched = self._session_with_turn(native, turn)
            events.append(replace(
                event, session=enriched, kind="failed", turn_id=turn.turn_id,
                coverage_complete=True, error_code=turn.error_code, bucket_ids=turn.bucket_ids,
                retry_at=turn.retry_at, confirmed=True,
            ))
        return replace(batch, events=events)

    def confirm(self, session, sent_after, message):
        return self._confirm(session, sent_after, message, require_meter=True)

    def confirm_wake(self, session, sent_after, message):
        if session.latest_status != "completed":
            return "wake_predecessor_unverified"
        return self._confirm(session, sent_after, message, require_meter=False)

    def _confirm(self, session, sent_after, message, *, require_meter):
        try:
            current = self.client.session_state(session.app_id)
        except CloudCLIError:
            return None
        if not current or current.archived is not False:
            return None
        for name in ("app_id", "provider_id", "provider", "project_id", "project_path"):
            if getattr(current, name) != getattr(session, name):
                return "resume_session_identity_mismatch"
        if not require_meter:
            turn, scan_issue = self.rollout.match_wake_with_issue(session, session.latest_turn_id, sent_after, message)
        elif hasattr(self.rollout, "match_resume_with_issue"):
            turn, scan_issue = self.rollout.match_resume_with_issue(session, session.latest_turn_id, sent_after, message)
        else:
            turn, scan_issue = self.rollout.match_resume(session, session.latest_turn_id, sent_after, message), None
        if not turn:
            if scan_issue and current.running is False:
                return scan_issue
            return None
        if turn.settings_issue:
            return turn.settings_issue
        if turn.model is not None and turn.model != session.model:
            return "resume_model_mismatch"
        if turn.effort is not None and turn.effort != session.effort:
            return "resume_effort_mismatch"
        issue = turn.runtime_issue()
        if issue:
            # Codex can emit the input event before the context arrives.
            return issue if turn.work_started or turn.status != "running" else None
        if _normalize_effective_options(turn.effective_options) != _normalize_effective_options(session.effective_options):
            return "resume_effective_options_mismatch"
        for name in ("model", "effort", "permission_mode"):
            if getattr(current, name) != getattr(session, name):
                return f"resume_{name}_selection_mismatch"
        if turn.status in ("failed", "cancelled"):
            return f"resume_turn_{turn.status}"
        if not turn.work_started:
            return None
        if require_meter:
            scope = self._scope(current, turn)
            if scope is None or scope != session.scope:
                return "resume_account_scope_unverified" if turn.status == "completed" else None
        return turn.started_at
