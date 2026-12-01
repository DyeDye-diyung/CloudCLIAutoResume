"""Correlate the CloudCLI run registry with bounded Codex rollout evidence."""
from dataclasses import replace
from pathlib import Path
import time

from ..cloudcli import CloudCLIError
from .rollout import CodexRollout


class CodexRecovery:
    def __init__(self, client, auth_file: Path, binding, clock=time.time):
        self.client = client
        self.binding = binding
        self.clock = clock
        self.rollout = CodexRollout(auth_file.parent)
        self.awaiting_terminal = {}

    def session(self, app_id):
        try:
            session = self.client.session_state(app_id)
        except CloudCLIError:
            return None
        if not session or session.provider != "codex":
            return session
        turn = self.rollout.latest(session)
        return self._session_with_turn(session, turn) if turn else session

    def _session_with_turn(self, session, turn):
        return replace(
            session, latest_turn_id=turn.turn_id, latest_status=turn.status,
            scope=self.binding.check(
                session.model, project_path=session.project_path, turn_started_at=turn.started_at,
                creator_matches=lambda account, user: self.rollout.creator_matches(session, account, user),
            ),
            effective_options=turn.effective_options or None,
            settings_verified=bool(
                session.model and session.effort and session.permission_mode
                and session.model == turn.model and session.effort == turn.effort
                and turn.effective_options
            ),
        )

    def verify_turn(self, original):
        turn = self.rollout.latest(original)
        if (not turn or turn.turn_id != original.latest_turn_id or turn.status != "failed"
                or (turn.model, turn.effort, turn.effective_options) !=
                   (original.model, original.effort, original.effective_options)):
            return False
        scoped = self._session_with_turn(original, turn)
        return scoped.scope is not None and scoped.scope == original.scope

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
            turn = self.rollout.latest(native)
            if not turn or turn.status == "running":
                continue
            del self.awaiting_terminal[app_id]
            try:
                prefix, started = event.run_id.split(":", 1)
                run_at = int(started) / 1000
            except (ValueError, AttributeError):
                continue
            if (
                prefix != "cloudcli" or not turn.error_code or turn.status != "failed"
                or native.archived is not False or native.provider_id != event.session.provider_id
                or native.project_path != event.session.project_path
                or not -2 <= turn.started_at - run_at <= 120
                or turn.finished_at is None or not run_at <= turn.finished_at <= now + 2
            ):
                continue
            enriched = self._session_with_turn(native, turn)
            events.append(replace(
                event, session=enriched, kind="failed", turn_id=turn.turn_id,
                coverage_complete=True, error_code=turn.error_code, bucket_ids=turn.bucket_ids,
                retry_at=turn.retry_at, confirmed=True,
            ))
        return replace(batch, events=events)

    def confirm(self, session, sent_after, message):
        try:
            current = self.client.session_state(session.app_id)
        except CloudCLIError:
            return None
        if not current or current.provider_id != session.provider_id or current.archived is not False:
            return None
        if (
            current.project_path != session.project_path or current.provider != session.provider
            or (current.model, current.effort, current.permission_mode) !=
               (session.model, session.effort, session.permission_mode)
        ):
            return None
        turn = self.rollout.confirm(session, session.latest_turn_id, sent_after, message)
        if not turn or (turn.model, turn.effort, turn.effective_options) != (
            session.model, session.effort, session.effective_options,
        ):
            return None
        return turn.started_at
