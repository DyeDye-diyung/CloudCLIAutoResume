"""Persistent observer and single-attempt resume scheduler."""
from contextlib import contextmanager, nullcontext
from dataclasses import asdict, replace
from collections.abc import Callable
import fcntl
import time
from uuid import uuid4

from .config import Config
from .notify import queue_notice
from .providers.base import AccountScope, Interruption, MeterScope, QuotaScope, QuotaSnapshot, QuotaWindow, RunEvent, Session
from .state import StateStore

ACTIVE = {"observed", "waiting_quota", "ready"}
WATCHING = {"observed", "waiting_quota", "ready", "dispatching", "accepted"}
COMPATIBLE_SETTINGS = (
    "app_id", "provider", "project_id", "project_path", "provider_id", "model",
    "effort", "permission_mode", "scope", "effective_options",
)


def scope_key(provider: str, scope: QuotaScope | None) -> str:
    if scope is None:
        return f"{provider}:unbound"
    if isinstance(scope, MeterScope):
        return f"{provider}:meter:{scope.meter}"
    # Length prefixes keep account and meter values unambiguous.
    return f"{provider}:{len(scope.account_ref)}:{scope.account_ref}:{scope.meter}"


def _scope_from_record(scope):
    if not scope:
        return None
    return AccountScope(**scope) if "account_ref" in scope else MeterScope(**scope)


def session_from_record(record: dict) -> Session:
    return Session(**{**record, "scope": _scope_from_record(record["scope"])})


def resume_message(prompt: str, request_id: str) -> str:
    return f"{prompt.strip()}\n\n[CloudCLIAutoResume:{request_id}]"


def cancel_task(store: StateStore, task_id: str, now: float) -> bool:
    with store.edit() as state:
        task = state["tasks"].get(task_id)
        if task is None or task["status"] not in ACTIVE | {"needs_attention"}:
            return False
        task.update(status="cancelled", reason="local_cancel", closed_at=now)
        return True


def _record_wake_run(state, event, peer):
    """Retain only the most recent observed foreground run per web session."""
    session = event.session
    if session.provider not in ("codex", "antigravity") or not event.started_at or not event.run_id:
        return
    runs = state.setdefault("wake_runs", {})
    key = session.app_id
    row = runs.get(key)
    if row and row["started"] > event.started_at:
        return
    if not row or row["run_id"] != event.run_id:
        if len(runs) >= 256 and key not in runs:
            del runs[min(runs, key=lambda k: runs[k]["started"])]
        row = runs[key] = dict(run_id=event.run_id, started=event.started_at,
                               provider=session.provider, valid=event.kind == "started", kind="started", peer=peer)
    for name in ("project_id", "project_path", "provider_id", "model", "effort", "permission_mode"):
        value = getattr(session, name)
        if row.get(name) is not None and row[name] != value:
            row["valid"] = False
        row[name] = value
    if session.archived is not False or session.background_active:
        row["valid"] = False
    if not event.coverage_complete:
        if event.kind == "observed" and row["valid"]:
            if event.codex_turn_complete and row["kind"] == "started":
                row.update(kind="turn_complete", ended=event.observed_at)
                return
            # The registry drops this run on the next idle snapshot.
            if row["kind"] == "turn_complete" and session.running is False:
                return
        row["valid"] = False
    if not event.coverage_complete or event.kind in ("failed", "cancelled", "completed"):
        row.update(kind=event.kind, ended=event.observed_at)


class Scheduler:
    def __init__(
        self,
        store,
        config: Config,
        adapters,
        session_state,
        clock=time.time,
        *,
        manual_review=None,
        peer_store: StateStore | None = None,
        peer_reconcile: Callable[[Session, dict | None], str] | None = None,
        peer_baseline_capture: Callable[[Session], dict | None] | None = None,
    ):
        self.store = store
        self.config = config
        self.adapters = adapters
        self.session_state: Callable[[str], Session | None] = session_state
        self.clock = clock
        self.manual_review = manual_review
        self.peer_store = peer_store
        self.peer_reconcile = peer_reconcile
        self.peer_baseline_capture = peer_baseline_capture
        self._peer_coordination_enabled = bool(
            peer_store is not None or peer_reconcile is not None or peer_baseline_capture is not None
        )
        self.auto_since = None

    @contextmanager
    def _cross_store_lock(self):
        if self.peer_store is None:
            yield
            return
        mine = self.store.directory.resolve(strict=False)
        theirs = self.peer_store.directory.resolve(strict=False)
        root_dir = mine if theirs.is_relative_to(mine) else (
            theirs if mine.is_relative_to(theirs) else sorted((mine, theirs), key=str)[0]
        )
        with StateStore(root_dir)._lock("codex_dispatch.lock", fcntl.LOCK_EX):
            yield

    @staticmethod
    def _same_native_codex_thread(task: dict, session: Session) -> bool:
        task_session = task.get("session") or {}
        return (
            session.provider == "codex"
            and bool(session.provider_id)
            and task_session.get("provider") == "codex"
            and task_session.get("provider_id") == session.provider_id
        )

    def _supersede_peer_codex_tasks(self, event: RunEvent, now: float) -> None:
        if (
            self.peer_store is None
            or event.session.provider != "codex"
            or not event.session.provider_id
            or event.kind not in {"started", "completed", "cancelled", "approval"}
        ):
            return
        with self.peer_store.edit() as peer_state:
            for peer_task in peer_state["tasks"].values():
                if (
                    self._same_native_codex_thread(peer_task, event.session)
                    and peer_task["status"] in ACTIVE
                    and event.observed_at >= peer_task["interrupted_at"]
                ):
                    status = "cancelled" if event.kind == "cancelled" else "superseded"
                    peer_task.update(status=status, reason=f"peer_session_{event.kind}", closed_at=now)

    @staticmethod
    def _peer_handles_codex_turn(peer_state: dict | None, session: Session, turn_id: str | None) -> bool:
        if not peer_state or session.provider != "codex" or not session.provider_id or not turn_id:
            return False
        for peer_task in peer_state["tasks"].values():
            if not Scheduler._same_native_codex_thread(peer_task, session):
                continue
            if peer_task.get("turn_id") != turn_id:
                continue
            if (
                peer_task.get("dispatch") is not None
                or peer_task.get("resumed_at") is not None
                or peer_task.get("status") in {"waiting_quota", "ready", "dispatching", "accepted", "resumed"}
            ):
                return True
        return False

    @staticmethod
    def _peer_supersedes_codex_task(peer_state: dict | None, task: dict, original: Session) -> bool:
        if not peer_state or original.provider != "codex" or not original.provider_id:
            return False
        for peer_task in peer_state["tasks"].values():
            if not Scheduler._same_native_codex_thread(peer_task, original):
                continue
            same_turn = peer_task.get("turn_id") == original.latest_turn_id
            newer_turn = (
                peer_task.get("turn_id") not in (None, original.latest_turn_id)
                and peer_task.get("interrupted_at", 0) >= task["interrupted_at"]
            )
            if newer_turn or (
                same_turn
                and (
                    peer_task.get("dispatch") is not None
                    or peer_task.get("resumed_at") is not None
                    or peer_task.get("status") in {"dispatching", "accepted", "resumed"}
                )
            ):
                return True
        return False

    def _run_peer_reconcile(
        self,
        original: Session,
        baseline: dict | None,
        *,
        peer_has_history: bool = False,
    ) -> tuple[str, dict | None]:
        if self.peer_reconcile is None:
            return "peer_session_state_unverified", None
        try:
            result = self.peer_reconcile(original, baseline, peer_has_history=peer_has_history)
        except TypeError:
            result = self.peer_reconcile(original, baseline)
        if isinstance(result, tuple) and len(result) == 2:
            return str(result[0]), result[1]
        return str(result), None

    def start_auto(self):
        with self.store.edit() as state:
            self.auto_since = state.setdefault("auto_since", self.clock())
            for task in state["tasks"].values():
                if task["status"] in {"waiting_quota", "ready"} and task["interrupted_at"] < self.auto_since:
                    task.update(status="observed", reason="before_auto_activation", next_check_at=None)

    def cap_waiting_checks(self) -> None:
        limit = self.clock() + self.config.waiting_quota_interval
        with self.store.edit() as state:
            for task in state["tasks"].values():
                if task["status"] == "waiting_quota":
                    task["next_check_at"] = min(task["next_check_at"], limit)

    def record_observations(self, batch) -> None:
        # Capture peer baselines BEFORE acquiring any file locks so cross-entry HTTP I/O
        # never blocks state.lock or codex_dispatch.lock.
        peer_baselines: dict[tuple[str, str], dict | None] = {}
        wake_peers = {}
        if self._peer_coordination_enabled:
            for event in batch.events:
                sess = event.session
                if (self.config.wake_entries and event.kind == "started" and event.coverage_complete
                        and sess.provider == "codex" and sess.provider_id and self.peer_baseline_capture):
                    wake_peers[sess.app_id] = self.peer_baseline_capture(replace(sess, latest_status="started"))
                if (
                    sess.provider == "codex"
                    and event.kind in {"failed", "observed"}
                    and sess.provider_id
                    and event.turn_id
                ):
                    bkey = (sess.provider_id, event.turn_id)
                    if bkey not in peer_baselines:
                        if self.peer_baseline_capture is not None:
                            captured = self.peer_baseline_capture(
                                replace(sess, latest_turn_id=event.turn_id, latest_status=event.kind)
                            )
                            peer_baselines[bkey] = (
                                captured
                                if isinstance(captured, dict)
                                else {
                                    "state": "unverified",
                                    "unverified": True,
                                    "reason": "peer_client_unavailable",
                                }
                            )
                        else:
                            peer_baselines[bkey] = {
                                "state": "unverified",
                                "unverified": True,
                                "reason": "peer_baseline_capture_missing",
                            }
        has_codex_events = (
            self.peer_store is not None
            and any(event.session.provider == "codex" for event in batch.events)
        )
        has_wake_events = "fork_antigravity" in self.config.wake_entries and any(
            event.session.provider == "antigravity" for event in batch.events
        )
        lock_ctx = self._cross_store_lock() if has_codex_events or has_wake_events else nullcontext()
        with lock_ctx:
            # Read peer_store BEFORE self.store.edit() so two state.lock descriptors are never nested.
            peer_state = self.peer_store.read() if has_codex_events else None
            with self.store.edit() as state:
                for event in batch.events:
                    if self.config.wake_entries and (
                        event.session.provider == "codex" or "fork_antigravity" in self.config.wake_entries
                    ):
                        _record_wake_run(state, event, wake_peers.get(event.session.app_id))
                    self._record_event(
                        state, event, peer_state=peer_state, peer_baselines=peer_baselines,
                    )
                state["cursors"] = batch.cursors
                state["discovery"] = batch.discovery
                self._prune(state, self.clock())
            if has_codex_events:
                now = self.clock()
                for event in batch.events:
                    self._supersede_peer_codex_tasks(event, now)

    def record_manual_interruption(self, state, event):
        """Queue one operator-attested interruption in the caller's state transaction."""
        return self._record_event(state, event)

    def _record_event(
        self,
        state: dict,
        event: RunEvent,
        *,
        peer_state: dict | None = None,
        peer_baselines: dict[tuple[str, str], dict | None] | None = None,
    ) -> None:
        session = event.session
        now = self.clock()
        if event.observed_at < now - self.config.terminal_retention:
            return
        matches = [
            task for task in state["tasks"].values()
            if (
                (task["session"]["app_id"] == session.app_id and task["session"]["provider"] == session.provider)
                or self._same_native_codex_thread(task, session)
            )
        ]
        for task in matches:
            if (task["status"] in ACTIVE and event.observed_at >= task["interrupted_at"]
                    and self._replaces(event, task)):
                status = "cancelled" if event.kind == "cancelled" else "superseded"
                task.update(status=status, reason=f"session_{event.kind}", closed_at=now)

        adapter = self.adapters.get(session.provider)
        if event.kind not in {"failed", "observed"}:
            return
        if self.auto_since is not None and event.observed_at < self.auto_since:
            return
        limit = adapter.classify_terminal(event) if adapter else None
        if limit is None:
            limit = Interruption("unknown_failure", source="cloudcli_observation")
        duplicate = next(
            (item for item in matches if self._same_failure(item, event)), None,
        )
        if (
            duplicate is None
            and limit.confirmed
            and limit.source == "operator_attested"
        ):
            duplicate = next(
                (
                    item
                    for item in reversed(matches)
                    if item["status"] == "observed"
                    and item.get("turn_id") is None
                    and item.get("dispatch") is None
                    and item.get("resumed_at") is None
                    and (item.get("interruption") or {}).get("source") != "operator_attested"
                ),
                None,
            )
        diagnostic_upgrade = (
            duplicate is not None
            and duplicate["status"] == "observed"
            and duplicate.get("reason") in {None, "unknown", "unknown_failure"}
            and limit.kind not in {"unknown", "unknown_failure"}
        )
        operator_override = (
            duplicate is not None
            and limit.confirmed
            and limit.source == "operator_attested"
            and duplicate.get("dispatch") is None
            and duplicate.get("resumed_at") is None
            and (duplicate.get("interruption") or {}).get("source") != "operator_attested"
            and (
                duplicate["status"] == "observed"
                or (
                    duplicate["status"] == "needs_attention"
                    and duplicate.get("failure_stage") == "pre_queue"
                )
            )
        )
        if duplicate is not None and not operator_override and (
            duplicate["status"] != "observed" or (not limit.confirmed and not diagnostic_upgrade)
        ):
            return
        candidate_session = replace(session, latest_turn_id=event.turn_id, latest_status=event.kind)
        can_wait, reason = self._can_wait(adapter, event, limit, candidate_session)
        peer_baseline = None
        if can_wait and candidate_session.provider == "codex":
            effective_peer_state = (
                peer_state
                if peer_state is not None
                else (self.peer_store.read() if self.peer_store is not None else None)
            )
            if self._peer_handles_codex_turn(effective_peer_state, candidate_session, event.turn_id):
                can_wait, reason = False, "peer_entry_already_handling_turn"
            elif self._peer_coordination_enabled:
                bkey = (candidate_session.provider_id or "", event.turn_id or "")
                if peer_baselines is not None and bkey in peer_baselines:
                    peer_baseline = peer_baselines[bkey]
                if not isinstance(peer_baseline, dict):
                    peer_baseline = {
                        "state": "unverified",
                        "unverified": True,
                        "reason": "peer_client_unavailable",
                    }
                if peer_baseline.get("blocked_reason"):
                    can_wait, reason = False, str(peer_baseline["blocked_reason"])
                    peer_baseline = None
        old_group_id = None
        if duplicate is None:
            task_id = uuid4().hex
            task = {
                "task_id": task_id, "group_id": None, "check_count": 0, "retry_count": 0,
                "resumed_at": None, "closed_at": None, "simulation": False, "dispatch": None,
            }
            state["tasks"][task_id] = task
        else:
            task = duplicate
            if can_wait:
                old_group_id = task.get("group_id") if operator_override else None
                if operator_override:
                    task["group_id"] = None
                    task["retry_count"] = 0
                    task.pop("blocking_windows", None)
                task.pop("failure_stage", None)
                task["closed_at"] = None
        task.update(
            session=asdict(candidate_session), run_id=event.run_id, turn_id=event.turn_id,
            interruption=asdict(limit), status="waiting_quota" if can_wait else "observed",
            interrupted_at=event.observed_at, reason=reason, resets_at=limit.retry_at,
            noticed_reset=limit.retry_at, reset_noticed=limit.retry_at is not None, next_check_at=None,
            retry_deadline_at=event.observed_at + self.config.max_wait_age,
        )
        if peer_baseline is not None:
            task["peer_baseline"] = peer_baseline
        else:
            task.pop("peer_baseline", None)
        if can_wait:
            reset_check = (limit.retry_at + self.config.reset_buffer) if limit.retry_at is not None else now
            task["next_check_at"] = min(max(now, reset_check), now + self.config.waiting_quota_interval,
                                        task["retry_deadline_at"])
            self._attach_group(state, task, now)
            if old_group_id and old_group_id != task.get("group_id"):
                remaining_old = [
                    other for other in state["tasks"].values() if other.get("group_id") == old_group_id
                ]
                if not remaining_old:
                    outbox = state["notification_outbox"].get(old_group_id)
                    if outbox and not outbox.get("delivery"):
                        state["notification_outbox"].pop(old_group_id, None)
                        state["quota_groups"].pop(old_group_id, None)
                    elif outbox:
                        outbox["pending"] = None
            elif old_group_id:
                has_attention = any(
                    other.get("group_id") == old_group_id and other.get("status") == "needs_attention"
                    for other in state["tasks"].values()
                )
                if not has_attention:
                    pending = (state["notification_outbox"].get(old_group_id) or {}).get("pending")
                    if isinstance(pending, dict) and isinstance(pending.get("kinds"), list):
                        pending["kinds"] = [k for k in pending["kinds"] if k != "needs_attention"]
        elif (self.manual_review and self.manual_review(session) and limit.confirmed
              and reason != "peer_entry_already_handling_turn"
              and (limit.resumable or limit.kind in {"credits_exhausted", "antigravity_credits_exhausted"})
              and event.turn_id and event.run_id and event.coverage_complete):
            self._attach_group(state, task, now)
            self._attention(state, task, reason, now)
        return task

    @staticmethod
    def _same_failure(task: dict, event: RunEvent) -> bool:
        if task["turn_id"] and event.turn_id:
            return task["turn_id"] == event.turn_id
        return task["run_id"] == event.run_id

    @staticmethod
    def _replaces(event: RunEvent, task: dict) -> bool:
        if event.kind in {"completed", "cancelled"}:
            # Unknown ordering is unsafe, so close an existing candidate when a
            # terminal signal arrives at or after its failure observation.
            return True
        if event.kind == "approval":
            return True
        return event.kind == "started" and event.run_id != task["run_id"]

    @staticmethod
    def _can_wait(adapter, event, limit, session) -> tuple[bool, str]:
        if (not adapter or not limit.confirmed or not limit.resumable
                or not event.coverage_complete or not event.turn_id or not event.run_id):
            return False, limit.kind
        settings = adapter.validate_resume(session)
        if settings.status != "ready":
            return False, settings.reason
        if not session.scope or not session.provider_id or not session.project_path or not session.project_id:
            return False, "identity_or_session_unverified"
        return True, "quota_interruption_confirmed"

    def _attach_group(self, state, task, now) -> None:
        session = session_from_record(task["session"])
        signature = [scope_key(session.provider, session.scope), []]
        active_groups = {
            other["group_id"] for other in state["tasks"].values()
            if other["status"] == "waiting_quota" and other is not task
        }
        active_groups.update(other["group_id"] for other in state["tasks"].values()
                             if other["status"] == "needs_attention" and not other["check_count"]
                             and state["notification_outbox"].get(other["group_id"], {}).get("pending"))
        group_id = next((key for key, row in state["quota_groups"].items()
                         if row["signature"][0] == signature[0] and key in active_groups), None)
        kind = "affected_added" if group_id else "interrupted"
        if group_id is None:
            group_id = uuid4().hex
            state["quota_groups"][group_id] = {"signature": signature, "created_at": now}
        task["group_id"] = group_id
        queue_notice(state, group_id, kind, now, self.config.notification_delay)

    def refresh_unbound(self, provider: str, *, force: bool = False) -> QuotaSnapshot | None:
        key = scope_key(provider, None)
        state = self.store.read()
        recent = state["snapshots"].values()
        if not force and any(item["provider"] == provider
                             and item["observed_at"] + self.config.idle_quota_interval > self.clock()
                             for item in recent):
            return None
        if not force and any(task["session"]["provider"] == provider and task["status"] in {"waiting_quota", "ready"}
                             for task in state["tasks"].values()):
            return None
        snapshot = self.adapters[provider].read_quota(None)
        with self.store.edit() as state:
            state["snapshots"][key] = asdict(snapshot)
        return snapshot

    def next_quota_check(self, provider: str, *, eligible=None) -> float | None:
        return min((task["next_check_at"] for task in self.store.read()["tasks"].values()
                    if task["session"]["provider"] == provider and task["status"] in {"waiting_quota", "ready"}
                    and (eligible is None or eligible(session_from_record(task["session"])))),
                   default=None)

    def _reconcile_with_peer(
        self,
        task: dict,
        original: Session,
        peer_state: dict | None,
        *,
        local_mismatch_closes: bool = False,
    ) -> tuple[bool, dict | None]:
        action = self._reconcile(original, self.session_state(original.app_id))
        if action == "superseded":
            self._update(task, close="superseded")
            return False, None
        if action == "unknown":
            self._update(task, retry="session_state_unverified")
            return False, None
        if action != "match":
            if local_mismatch_closes:
                self._update(task, close="superseded")
            else:
                self._update(task, attention=action)
            return False, None

        updated_peer_baseline = None
        if original.provider == "codex" and self._peer_coordination_enabled:
            if self._peer_supersedes_codex_task(peer_state, task, original):
                self._update(task, close="superseded")
                return False, None
            peer_has_history = bool(
                peer_state
                and any(
                    self._same_native_codex_thread(pt, original)
                    for pt in peer_state["tasks"].values()
                )
            )
            peer_action, updated_peer_baseline = self._run_peer_reconcile(
                original, task.get("peer_baseline"), peer_has_history=peer_has_history,
            )
            if peer_action == "superseded":
                self._update(task, close="superseded")
                return False, None
            if peer_action == "peer_session_replaced":
                self._update(task, close="superseded", close_reason="peer_session_replaced")
                return False, None
            if peer_action in {"unknown", "peer_session_state_unverified"}:
                self._update(
                    task,
                    retry=(
                        "peer_session_state_unverified"
                        if peer_action == "peer_session_state_unverified"
                        else "session_state_unverified"
                    ),
                )
                return False, None
            if peer_action != "match":
                self._update(task, attention=peer_action)
                return False, None
        return True, updated_peer_baseline

    def tick(self, should_stop=None, *, quota_changed: str | None = None, eligible=None) -> None:
        now = self.clock()
        due = [
            task for task in self.store.read()["tasks"].values()
            if task["status"] in {"waiting_quota", "ready"}
            and (task["next_check_at"] <= now or task["session"]["provider"] == quota_changed)
        ]
        peer_state_snap = self.peer_store.read() if self.peer_store is not None else None
        # Read each account/meter at most once per due batch, even across buckets.
        readings = {}
        for task in sorted(due, key=lambda item: (item["next_check_at"], item["interrupted_at"])):
            if should_stop is not None and should_stop():
                return
            original = session_from_record(task["session"])
            if eligible is not None and not eligible(original):
                continue
            if self.clock() >= task["retry_deadline_at"]:
                self._update(task, attention="retry_deadline_reached")
                continue
            matched, updated_peer_baseline = self._reconcile_with_peer(
                task, original, peer_state_snap,
            )
            if not matched:
                continue
            key = scope_key(original.provider, original.scope)
            adapter = self.adapters[original.provider]
            if key not in readings:
                readings[key] = adapter.read_quota(original.scope)
            snapshot = readings[key]
            decision = adapter.decide_readiness(
                Interruption(**task["interruption"]), snapshot, original, self.clock(),
            )
            if snapshot.provider == original.provider and snapshot.status == "auth_required":
                self._update(task, attention="quota_authentication_required", snapshot=snapshot)
            elif (snapshot.provider != original.provider or not original.scope
                    or snapshot.scope != original.scope):
                self._update(task, retry="quota_scope_unverified", peer_baseline=updated_peer_baseline)
            elif not -1 <= self.clock() - snapshot.observed_at < self.config.quota_freshness:
                self._update(
                    task, retry="quota_snapshot_stale", snapshot=snapshot, peer_baseline=updated_peer_baseline,
                )
            elif decision.status == "ready":
                self._update(task, ready=True, snapshot=snapshot, peer_baseline=updated_peer_baseline)
            elif decision.status == "wait" and decision.next_check_at and decision.next_check_at > self.clock():
                self._update(task, reset=decision.next_check_at, snapshot=snapshot,
                             blocking_windows=decision.blocking_windows, peer_baseline=updated_peer_baseline)
            elif decision.status == "attention":
                self._update(task, attention=decision.reason, snapshot=snapshot)
            else:
                self._update(task, retry=decision.reason, snapshot=snapshot,
                             blocking_windows=decision.blocking_windows, peer_baseline=updated_peer_baseline)

    @staticmethod
    def _reconcile(original: Session, current: Session | None) -> str:
        if current is None:
            return "unknown"
        if current.archived is True or current.running is True or current.background_active is True:
            return "superseded"
        if current.latest_turn_id and current.latest_turn_id != original.latest_turn_id:
            return "superseded"
        if current.latest_status in {"completed", "cancelled", "approval"}:
            return "superseded"
        for name in ("app_id", "provider", "project_id", "project_path", "provider_id"):
            if getattr(current, name) is not None and getattr(current, name) != getattr(original, name):
                return "superseded"
        for name in ("model", "effort", "permission_mode", "effective_options", "scope"):
            if getattr(current, name) is not None and getattr(current, name) != getattr(original, name):
                return f"original_{name}_changed"
        if current.latest_turn_id == original.latest_turn_id and current.settings_reason:
            return current.settings_reason
        if (not current.settings_verified or current.latest_status != "failed"
                or current.latest_turn_id != original.latest_turn_id or current.running is not False
                or current.archived is not False or current.background_active is not False
                or any(getattr(current, name) != getattr(original, name) for name in COMPATIBLE_SETTINGS)):
            return "unknown"
        return "match"

    def _update(self, task, *, ready=False, reset=None, retry=None, close=None, close_reason=None, attention=None,
                snapshot=None, blocking_windows=(), peer_baseline=None):
        now = self.clock()
        with self.store.edit() as state:
            saved = state["tasks"].get(task["task_id"])
            # A cancel from another process may have arrived during the network call.
            if saved is None or saved != task or saved["status"] not in {"waiting_quota", "ready"}:
                return
            if isinstance(peer_baseline, dict):
                saved["peer_baseline"] = peer_baseline
            if snapshot:
                state["snapshots"][scope_key(snapshot.provider, snapshot.scope)] = asdict(snapshot)
                saved["check_count"] += 1
            if blocking_windows:
                saved["blocking_windows"] = [
                    {"bucket_id": window.bucket_id, "kind": window.kind,
                     "window_id": window.window_id, "resets_at": window.resets_at}
                    for window in blocking_windows
                ]
            if close:
                saved.update(status=close, closed_at=now, reason=close_reason or "session_state_changed")
            elif attention:
                self._attention(state, saved, attention, now)
            elif retry:
                self._defer(state, saved, retry, now)
            elif ready:
                group_id = saved.get("group_id")
                already_notified = bool(
                    group_id and not state["notification_outbox"].get(group_id, {}).get("pending")
                )
                was_blocked = (
                    saved.get("status") == "waiting_quota"
                    and saved.get("reason") != "quota_recheck_after_send"
                    and (
                        already_notified
                        or saved.get("reason") == "quota_still_limited"
                        or bool(saved.get("blocking_windows"))
                    )
                )
                saved.update(status="ready", reason="quota_and_session_confirmed", retry_count=0,
                             resets_at=None, blocking_windows=[],
                             next_check_at=min(now + self.config.quota_freshness, saved["retry_deadline_at"]))
                if was_blocked and group_id:
                    queue_notice(state, group_id, "quota_recovered", now, self.config.notification_delay)
            elif reset:
                threshold = self.config.notification_reset_threshold
                previous = saved["noticed_reset"]
                if saved["reset_noticed"] and (previous is None or abs(previous - reset) >= threshold):
                    queue_notice(state, saved["group_id"], "reset_changed", now, self.config.notification_delay)
                    saved["noticed_reset"] = reset
                if not saved["reset_noticed"]:
                    saved.update(noticed_reset=reset, reset_noticed=True)
                saved.update(
                    status="waiting_quota", reason="quota_still_limited", resets_at=reset, retry_count=0,
                    next_check_at=min(reset + self.config.reset_buffer, now + self.config.waiting_quota_interval,
                                      saved["retry_deadline_at"]),
                )

    def _defer(self, state, task, reason, now):
        count = task["retry_count"] + 1
        if count >= self.config.max_checks or now >= task["retry_deadline_at"]:
            task["retry_count"] = count
            self._attention(state, task, reason, now)
            return
        if task["resets_at"] is not None and task["resets_at"] <= now:
            task["resets_at"] = None
            if task["noticed_reset"] is not None:
                queue_notice(state, task["group_id"], "reset_changed", now, self.config.notification_delay)
                task["noticed_reset"] = None
        delay = min(self.config.retry_base * (2 ** min(count - 1, 30)), self.config.retry_max,
                    self.config.waiting_quota_interval)
        task.update(status="waiting_quota", reason=reason, retry_count=count,
                    next_check_at=min(now + delay, task["retry_deadline_at"]))

    def _attention(self, state, task, reason, now):
        post_queue = (
            task.get("dispatch") is not None
            or task.get("status") in {"waiting_quota", "ready", "dispatching", "accepted"}
        )
        task.update(
            status="needs_attention",
            reason=reason,
            failure_stage="resume_failed" if post_queue else "pre_queue",
            closed_at=now,
            next_check_at=None,
        )
        if task["group_id"]:
            notice_kind = "resume_failed" if (post_queue and not task.get("simulation")) else "needs_attention"
            queue_notice(state, task["group_id"], notice_kind, now, self.config.notification_delay)

    def recover_simulated_claims(self):
        with self.store.edit() as state:
            for task in state["tasks"].values():
                if task.get("simulation") and task["status"] in {"dispatching", "accepted"}:
                    self._attention(state, task, "dispatch_outcome_uncertain", self.clock())

    def dispatch_next(self, eligible, send):
        """Persist one send attempt per launch interval before touching the transport."""
        now = self.clock()
        tasks = list(self.store.read()["tasks"].values())
        peer_state = self.peer_store.read() if self.peer_store is not None else None
        peer_tasks = list(peer_state["tasks"].values()) if peer_state is not None else []
        cooling = {
            scope_key(session.provider, session.scope)
            for task in (*tasks, *peer_tasks)
            if not task.get("simulation") and (task["dispatch"] or {}).get(
                "claimed_at", float("-inf"),
            ) > now - self.config.launch_interval
            for session in (session_from_record(task["session"]),)
        }
        for task in sorted(tasks, key=lambda row: row["interrupted_at"]):
            if task["status"] != "ready":
                continue
            if self.auto_since is not None and task["interrupted_at"] < self.auto_since:
                continue
            original = session_from_record(task["session"])
            if scope_key(original.provider, original.scope) in cooling:
                continue
            if not eligible(original):
                continue
            matched, updated_peer_baseline = self._reconcile_with_peer(
                task, original, peer_state,
            )
            if not matched:
                continue
            request_id = self._claim(
                task,
                original,
                simulation=False,
                peer_verified=True,
                peer_baseline=updated_peer_baseline,
            )
            if request_id is None:
                continue
            try:
                result = send(original, resume_message(self.config.resume_prompt, request_id))
            except Exception:
                result = "ambiguous"
            self._record_native_send(task["task_id"], request_id, result)
            return request_id
        return None

    def _record_native_send(self, task_id, request_id, result):
        reason = getattr(result, "reason", None)
        result = getattr(result, "status", result)
        now = self.clock()
        with self.store.edit() as state:
            task = state["tasks"][task_id]
            if task["status"] != "dispatching" or task["dispatch"]["request_id"] != request_id:
                return
            if result == "conflict":
                task.update(status="superseded", reason="native_session_busy", closed_at=now)
            elif result in {"rejected", "not_sent"}:
                self._attention(state, task, reason or f"native_{result}", now)
            elif result == "accepted":
                task.update(status="accepted", reason="native_awaiting_run_evidence")
            else:
                task["reason"] = "native_outcome_uncertain"

    def confirm_dispatches(self, confirm, should_stop=None):
        """Resolve persisted sends, including after a process restart."""
        now = self.clock()
        pending = [
            task for task in self.store.read()["tasks"].values()
            if task["status"] in {"dispatching", "accepted"} and not task.get("simulation")
        ]
        for task in pending:
            if should_stop is not None and should_stop():
                return
            dispatch = task["dispatch"]
            try:
                started_at = confirm(
                    session_from_record(task["session"]), dispatch["claimed_at"],
                    resume_message(self.config.resume_prompt, dispatch["request_id"]),
                )
            except (OSError, ValueError):
                started_at = None
            verified = (type(started_at) in (float, int) and
                        dispatch["claimed_at"] - 1 <= started_at <= now + 1)
            mismatch = started_at if isinstance(started_at, str) else None
            if not verified and not mismatch and now < dispatch["deadline_at"]:
                continue
            with self.store.edit() as state:
                saved = state["tasks"].get(task["task_id"])
                if saved != task:
                    continue
                if verified:
                    saved.update(status="resumed", reason="native_run_confirmed",
                                 resumed_at=started_at, closed_at=now)
                    queue_notice(state, saved["group_id"], "resumed", now, self.config.notification_delay)
                else:
                    self._attention(state, saved, mismatch or "dispatch_outcome_uncertain", now)

    def simulate(self, task_id: str, fixture_sender: Callable[[Session, str], bool]) -> str | None:
        """Claim and submit to an injected in-memory sender. The CLI cannot reach this method."""
        task = self.store.read()["tasks"].get(task_id)
        if not task or task["status"] != "ready":
            return None
        original = session_from_record(task["session"])
        peer_state = (
            self.peer_store.read()
            if (self.peer_store is not None and original.provider == "codex" and self._peer_coordination_enabled)
            else None
        )
        matched, updated_peer_baseline = self._reconcile_with_peer(
            task, original, peer_state, local_mismatch_closes=True,
        )
        if not matched:
            return None
        request_id = self._claim(
            task,
            original,
            simulation=True,
            peer_verified=True,
            peer_baseline=updated_peer_baseline,
        )
        if request_id is None:
            return None
        try:
            accepted = fixture_sender(original, request_id)
        except Exception:
            self.record_simulation(task_id, request_id, "uncertain")
            return request_id
        self.record_simulation(task_id, request_id, "accepted" if accepted is True else "failed")
        return request_id

    def _claim(self, task, original, *, simulation, peer_verified: bool = False, peer_baseline=None):
        if self._peer_coordination_enabled and original.provider == "codex" and not peer_verified:
            return None
        now = self.clock()
        needs_cross_lock = self.peer_store is not None and original.provider == "codex"
        lock_ctx = self._cross_store_lock() if needs_cross_lock else nullcontext()
        with lock_ctx:
            key = scope_key(original.provider, original.scope)
            if needs_cross_lock:
                peer_state = self.peer_store.read()
                for peer_task in peer_state["tasks"].values():
                    if not self._same_native_codex_thread(peer_task, original):
                        continue
                    same_turn = peer_task.get("turn_id") == original.latest_turn_id
                    newer_turn = (
                        peer_task.get("turn_id") not in (None, original.latest_turn_id)
                        and peer_task.get("interrupted_at", 0) >= task["interrupted_at"]
                    )
                    if newer_turn or (
                        same_turn
                        and (
                            peer_task.get("dispatch") is not None
                            or peer_task.get("resumed_at") is not None
                            or peer_task.get("status") in {"dispatching", "accepted", "resumed"}
                        )
                    ):
                        self._update(task, close="superseded")
                        return None
                peer_quota = peer_state["snapshots"].get(key)
                if peer_quota and peer_quota.get("recheck_after_dispatch") and any(
                    not pt.get("simulation")
                    and (pt.get("dispatch") or {}).get("claimed_at", float("-inf")) > now - self.config.launch_interval
                    for pt in peer_state["tasks"].values()
                    if (pt.get("session") or {}).get("scope") == task["session"]["scope"]
                ):
                    return None
            with self.store.edit() as state:
                saved = state["tasks"].get(task["task_id"])
                quota = state["snapshots"].get(key)
                if (saved != task or now >= task["next_check_at"] or not quota
                        or quota.get("recheck_after_dispatch")
                        or saved.get("dispatch") is not None
                        or not -1 <= now - quota["observed_at"] < self.config.quota_freshness):
                    return None
                snapshot = QuotaSnapshot(**{
                    **quota,
                    "scope": _scope_from_record(quota["scope"]),
                    "windows": tuple(QuotaWindow(**window) for window in quota["windows"]),
                })
                decision = self.adapters[original.provider].decide_readiness(
                    Interruption(**task["interruption"]), snapshot, original, now,
                )
                if snapshot.scope != original.scope or decision.status != "ready":
                    return None
                request_id = uuid4().hex
                if isinstance(peer_baseline, dict):
                    saved["peer_baseline"] = peer_baseline
                saved.update(status="dispatching", simulation=simulation,
                             dispatch={"request_id": request_id, "claimed_at": now,
                                       "deadline_at": now + self.config.confirmation_timeout})
                if not simulation:
                    quota["recheck_after_dispatch"] = True
                    for sibling in state["tasks"].values():
                        if sibling["status"] == "ready" and sibling["session"]["scope"] == saved["session"]["scope"]:
                            sibling.update(status="waiting_quota", reason="quota_recheck_after_send",
                                           next_check_at=now + self.config.launch_interval)
            if needs_cross_lock and not simulation:
                with self.peer_store.edit() as peer_state:
                    p_quota = peer_state["snapshots"].get(key)
                    if p_quota is not None:
                        p_quota["recheck_after_dispatch"] = True
                    for sibling in peer_state["tasks"].values():
                        if sibling["status"] == "ready" and sibling["session"]["scope"] == task["session"]["scope"]:
                            sibling.update(status="waiting_quota", reason="quota_recheck_after_send",
                                           next_check_at=now + self.config.launch_interval)
        return request_id

    def record_simulation(self, task_id: str, request_id: str, outcome: str) -> bool:
        now = self.clock()
        with self.store.edit() as state:
            task = state["tasks"].get(task_id)
            if (not task or not task["simulation"] or task["status"] not in {"dispatching", "accepted"}
                    or task["dispatch"]["request_id"] != request_id):
                return False
            if outcome == "accepted" and task["status"] == "dispatching":
                task.update(status="accepted", reason="simulated_acceptance")
            elif outcome == "running" and task["status"] == "accepted":
                task.update(status="resumed", reason="simulated_running", resumed_at=now, closed_at=now)
                queue_notice(state, task["group_id"], "resumed", now, self.config.notification_delay)
            elif outcome in {"uncertain", "failed"}:
                self._attention(state, task, f"simulated_dispatch_{outcome}", now)
            else:
                return False
            return True

    def _prune(self, state: dict, now: float) -> None:
        outbox = state["notification_outbox"]
        protected = {key for key, value in outbox.items() if value.get("pending") or value.get("delivery")}
        closed = [task for task in state["tasks"].values() if task["status"] not in WATCHING
                  or (task["status"] == "observed" and task["group_id"] is None)]
        for index, task in enumerate(sorted(
                closed, key=lambda item: item["closed_at"] or item["interrupted_at"], reverse=True)):
            timestamp = task["closed_at"] or task["interrupted_at"]
            if task["group_id"] not in protected and (index >= self.config.terminal_limit
                                                        or now - timestamp > self.config.terminal_retention):
                del state["tasks"][task["task_id"]]
        keep = {task["group_id"] for task in state["tasks"].values()} | protected
        for key in tuple(state["quota_groups"]):
            if key not in keep:
                del state["quota_groups"][key]
                outbox.pop(key, None)
        active_scopes = {group["signature"][0] for group in state["quota_groups"].values()}
        for key, snapshot in list(state["snapshots"].items()):
            if snapshot.get("scope") and key not in active_scopes:
                del state["snapshots"][key]
