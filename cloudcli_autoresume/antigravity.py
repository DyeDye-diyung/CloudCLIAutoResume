"""Independent observer for the authorized fork, within the existing sidecar."""

from collections import Counter
from dataclasses import asdict, replace
import logging
import os
from pathlib import Path
from queue import Empty, Queue
import stat
import time
from threading import Event, Thread

from .auth import ANTIGRAVITY_TOKEN_FILE, save_token, user_credential
from .cloudcli import CloudCLIClient, CloudCLIError, _fork_codex_version_supported
from .config import ConfigError, credential
from .notify import deliver_due, describe_binding_status, log_notice, queue_notice, send_wechat
from .providers.antigravity import (
    _TRANSIENT_STARTUP_STATUSES,
    AntigravityAdapter,
    EVIDENCE_GAPS,
    FORK_URL,
    ForkRuntime,
    STRUCTURED_CREDITS_ERROR_CODE,
    STRUCTURED_QUOTA_ERROR_CODE,
    classify_native_turn_error,
    confirm_resume,
    inspect_native,
    inspect_session,
    meter_diagnostics_from_snapshot,
    resume_target,
    send_resume,
    supported_model,
)
from .providers.base import QuotaSnapshot, RunEvent
from .providers.binding import CodexBinding, ForkCodexBinding
from .providers.codex import CodexAdapter
from .providers.recovery import CodexRecovery
from .providers.rollout import FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN
from .scheduler import Scheduler, scope_key
from .state import StateError, StateStore

LOG = logging.getLogger(__name__)


def fork_store(store):
    return StateStore(store.directory / "antigravity")


def _main_store_for_fork(store: StateStore) -> StateStore | None:
    if store.directory.name == "antigravity":
        return StateStore(store.directory.parent)
    return None


def fork_codex_binding_path(config) -> Path:
    base = Path(config.codex_binding_file).expanduser()
    return base.with_name("fork-codex-binding.json")


def build_official_codex_binding(config, *, instance_only: bool = True, research_wake=False) -> CodexBinding:
    return CodexBinding(
        Path(config.codex_binding_file).expanduser(),
        Path(config.codex_auth_file).expanduser(),
        config.codex_executable,
        cloudcli_url=config.cloudcli_url,
        instance_only=instance_only, research_wake=research_wake,
    )


def build_fork_codex_binding(
    config, *, fork_root: Path | None = None, official_binding: CodexBinding | None = None,
) -> ForkCodexBinding:
    official = official_binding or build_official_codex_binding(config, instance_only=True)
    return ForkCodexBinding(
        fork_codex_binding_path(config),
        Path(config.codex_auth_file).expanduser(),
        config.codex_executable,
        fork_root=fork_root,
        official_binding=official,
        cloudcli_url=FORK_URL,
    )


def build_codex_adapter(config, binding=None) -> CodexAdapter:
    return CodexAdapter(
        executable=config.codex_executable,
        auth_file=Path(config.codex_auth_file).expanduser(),
        timeout=config.quota_timeout,
        freshness=config.quota_freshness,
        binding=binding,
        watch_retry=config.waiting_quota_interval,
    )


def _valid_codex_quota_snapshot(snapshot: dict | QuotaSnapshot | None, *, freshness: float, now: float) -> bool:
    if snapshot is None:
        return False
    data = snapshot if isinstance(snapshot, dict) else asdict(snapshot)
    status = data.get("status")
    observed_at = data.get("observed_at")
    windows = data.get("windows") or ()
    if status not in {"available", "observed"} or type(observed_at) not in (int, float):
        return False
    if not -1 <= now - observed_at < freshness or data.get("reason"):
        return False
    pairs = set()
    for item in windows:
        w = item if isinstance(item, dict) else asdict(item)
        if w.get("resets_at") is None or w.get("used_percent") is None:
            return False
        pairs.add((w.get("window_id"), w.get("duration_minutes")))
    return pairs == {("primary", 300), ("secondary", 10080)}


def _latest_codex_snapshot_dict(*states: dict) -> dict | None:
    candidates = [
        row
        for state in states
        if isinstance(state, dict)
        for row in (state.get("snapshots") or {}).values()
        if isinstance(row, dict) and row.get("provider") == "codex"
    ]
    return max(candidates, key=lambda row: row.get("observed_at") or 0, default=None)


PEER_COORDINATION_DISABLED = "disabled"
PEER_STATE_ABSENT = "absent"
PEER_STATE_PRESENT = "present"
PEER_STATE_UNVERIFIED = "unverified"


def is_verified_peer_baseline(baseline: object) -> bool:
    if (
        not isinstance(baseline, dict)
        or bool(baseline.get("unverified"))
        or bool(baseline.get("blocked_reason"))
    ):
        return False
    state = baseline.get("state")
    synced = baseline.get("synced")
    if state == PEER_STATE_PRESENT or synced is True:
        app_id = baseline.get("app_id")
        return isinstance(app_id, str) and bool(app_id.strip())
    return state == PEER_STATE_ABSENT or synced is False


def _has_valid_private_token_file(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    return bool(
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_uid == os.getuid()
        and not (info.st_mode & 0o077)
        and info.st_size > 0
    )


def _token_file_gen(path: Path | None) -> tuple[int, int, int, int, int] | None:
    if path is None:
        return None
    try:
        info = path.lstat()
    except OSError:
        return None
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        return None
    return (info.st_ino, info.st_mtime_ns, info.st_mode, info.st_uid, info.st_size)


def _fork_peer_coordination_enabled(config, store: StateStore) -> bool:
    main_st = _main_store_for_fork(store)
    if main_st is None:
        return False
    if config is not None and config.antigravity_enabled:
        return True
    return (main_st.directory / "state.json").exists()


def capture_peer_codex_baseline(get_peer_client, session) -> dict | None:
    if session.provider != "codex":
        return None
    if not session.provider_id:
        return {
            "state": PEER_STATE_UNVERIFIED,
            "unverified": True,
            "reason": "peer_provider_id_missing",
        }
    try:
        peer_client = get_peer_client()
    except (CloudCLIError, ConfigError, OSError):
        peer_client = None
    if peer_client is None:
        return {
            "state": PEER_STATE_UNVERIFIED,
            "unverified": True,
            "reason": "peer_client_unavailable",
        }
    try:
        options = {"canonical_only": True} if session.latest_status == "started" else {}
        peer = peer_client.find_session_by_provider_id("codex", session.provider_id, session.project_path, **options)
    except (CloudCLIError, ConfigError, OSError):
        return {
            "state": PEER_STATE_UNVERIFIED,
            "unverified": True,
            "reason": "peer_query_failed",
        }
    if peer is None:
        return {
            "state": PEER_STATE_ABSENT,
            "synced": False,
            "app_id": None,
            "model": None,
            "effort": None,
            "permission_mode": None,
            "archived": False,
        }
    if peer.archived is True or peer.running is True or peer.background_active is True:
        return {"state": "blocked", "blocked_reason": "peer_session_active_or_archived"}
    if peer.archived is not False or peer.running is not False or peer.background_active is not False:
        return {
            "state": PEER_STATE_UNVERIFIED,
            "unverified": True,
            "reason": "peer_session_state_transitional",
        }
    return {
        "state": PEER_STATE_PRESENT,
        "synced": True,
        "app_id": peer.app_id,
        "model": peer.model,
        "effort": peer.effort,
        "permission_mode": peer.permission_mode,
        "archived": False,
    }


def reconcile_peer_codex_session_with_baseline(
    get_peer_client,
    original,
    baseline: dict | None,
    *,
    peer_has_history: bool = False,
    created_on_peer: bool = False,
    origin_verified_self: bool = False,
    canonical_only: bool = False,
) -> tuple[str, dict | None]:
    if original.provider != "codex":
        return "match", baseline
    if not original.provider_id:
        return "peer_session_state_unverified", None
    try:
        peer_client = get_peer_client()
    except (CloudCLIError, ConfigError, OSError):
        peer_client = None
    if peer_client is None:
        return "peer_session_state_unverified", None
    was_present_claim = (
        isinstance(baseline, dict)
        and not baseline.get("unverified")
        and not baseline.get("blocked_reason")
        and (baseline.get("state") == PEER_STATE_PRESENT or baseline.get("synced") is True)
    )
    raw_known_id = baseline.get("app_id") if was_present_claim else None
    expected_peer_app_id = (
        raw_known_id.strip()
        if isinstance(raw_known_id, str) and raw_known_id.strip()
        else None
    )
    verified_baseline = is_verified_peer_baseline(baseline)
    try:
        peer = peer_client.find_session_by_provider_id(
            "codex", original.provider_id, original.project_path, known_app_id=expected_peer_app_id,
            **({"canonical_only": True} if canonical_only else {}),
        )
    except (CloudCLIError, ConfigError, OSError):
        return "peer_session_state_unverified", None
    if peer is None:
        if was_present_claim:
            return "superseded", None
        if verified_baseline:
            return "match", baseline
        if peer_has_history or created_on_peer:
            return "superseded", None
        if not origin_verified_self:
            return "peer_baseline_unrecoverable", None
        return "match", {
            "state": PEER_STATE_ABSENT,
            "synced": False,
            "app_id": None,
            "model": None,
            "effort": None,
            "permission_mode": None,
            "archived": False,
        }
    if peer.archived is True or peer.running is True or peer.background_active is True:
        return "superseded", None
    if peer.archived is not False or peer.running is not False or peer.background_active is not False:
        return "peer_session_state_unverified", None
    if was_present_claim:
        if expected_peer_app_id is None:
            return "peer_session_identity_unverified", None
        if peer.app_id != expected_peer_app_id:
            return "peer_session_replaced", None
        for name in ("permission_mode", "model", "effort"):
            if getattr(peer, name) != baseline.get(name):
                return f"original_{name}_changed", None
        return "match", baseline
    if verified_baseline:
        for name in ("permission_mode", "model", "effort"):
            if getattr(peer, name) != baseline.get(name):
                return f"original_{name}_changed", None
        if peer.app_id != original.provider_id:
            return "peer_session_replaced", None
        if created_on_peer or not origin_verified_self or peer_has_history:
            return "peer_baseline_unrecoverable", None
        return "match", {
            "state": PEER_STATE_PRESENT,
            "synced": True,
            "app_id": peer.app_id,
            "model": None,
            "effort": None,
            "permission_mode": None,
            "archived": False,
        }
    for name in ("permission_mode", "model", "effort"):
        curr_val = getattr(peer, name)
        if curr_val is not None and curr_val != getattr(original, name):
            return f"original_{name}_changed", None
    if (
        created_on_peer
        or not origin_verified_self
        or peer_has_history
        or peer.app_id != original.provider_id
        or any(getattr(peer, name) is not None for name in ("permission_mode", "model", "effort"))
    ):
        return "peer_baseline_unrecoverable", None
    return "match", {
        "state": PEER_STATE_PRESENT,
        "synced": True,
        "app_id": peer.app_id,
        "model": None,
        "effort": None,
        "permission_mode": None,
        "archived": False,
    }


def reconcile_peer_codex_session(
    get_peer_client,
    original,
    baseline: dict | None,
    *,
    peer_has_history: bool = False,
    created_on_peer: bool = False,
    origin_verified_self: bool = False,
) -> str:
    action, _ = reconcile_peer_codex_session_with_baseline(
        get_peer_client,
        original,
        baseline,
        peer_has_history=peer_has_history,
        created_on_peer=created_on_peer,
        origin_verified_self=origin_verified_self,
    )
    return action


def fork_client(config, *, authenticated=False, exclude_session=None):
    token = None
    path = ANTIGRAVITY_TOKEN_FILE
    if authenticated:
        try:
            info = path.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ConfigError("antigravity_credential_file_permissions")
            token = credential("CLOUDCLI_ANTIGRAVITY_USER_TOKEN", default_file=path, use_environment=False)

    def renew(previous, refreshed):
        try:
            save_token(path, refreshed, previous=previous)
        except ConfigError:
            LOG.warning("Antigravity JWT 已在内存续期，私有文件更新失败")

    return CloudCLIClient(FORK_URL, timeout=config.cloudcli_timeout,
                          discovery_interval=config.discovery_interval, token=token, on_renewal=renew,
                          antigravity_fork=True, exclude_session=exclude_session)


def record_runtime(state, facts, now, *, live_notice=False):
    """Update observed installation generations, keeping any new identity quarantined."""
    previous = state.get("fork_runtime")
    status = facts["status"]
    if status != "verified":
        if previous and status in {
            "fork_or_agy_contract_unverified", "fork_runtime_configuration_changed", "fork_health_mismatch",
        }:
            _record_change(state, status, [facts.get("fork_version"), facts.get("agy_version")], now, live_notice)
        return status
    if previous is not None and previous["identity"] != facts["identity"]:
        change = "instance_identity_changed"
        state["fork_quarantined"] = True
    elif previous is None:
        change = "initial_discovery"
    else:
        state.pop("fork_quarantined", None)
        prev_gen = previous.get("fork_generation")
        curr_gen = facts.get("fork_generation")
        if (
            isinstance(prev_gen, list)
            and isinstance(curr_gen, list)
            and len(prev_gen) < len(curr_gen)
            and curr_gen[:len(prev_gen)] == prev_gen
            and previous.get("process") == facts.get("process")
        ):
            previous = {**previous, "fork_generation": curr_gen}
            state["fork_runtime"] = {**previous}
        agy_changed = previous["agy_generation"] != facts["agy_generation"]
        fork_changed = previous["fork_generation"] != facts["fork_generation"]
        if fork_changed and facts.get("strict_resume") and previous["process"] == facts["process"]:
            _record_change(state, "fork_restart_required", facts["fork_generation"], now, live_notice)
            return "fork_restart_required"
        if agy_changed and fork_changed:
            change = "fork_and_agy_changed"
        elif agy_changed:
            change = "agy_changed"
        elif fork_changed:
            change = "fork_changed"
        elif previous["process"] != facts["process"]:
            change = "fork_restarted"
        else:
            return "verified"
    if change != "instance_identity_changed":
        state["fork_runtime"] = facts
    signature = (facts["identity"] if change == "instance_identity_changed"
                 else [facts["agy_generation"], facts["fork_generation"], facts["process"]])
    _record_change(state, change, signature, now, live_notice)
    return change


def _record_change(state, change, signature, now, live_notice):
    evidence = {"kind": change, "signature": signature}
    if (live_notice and change not in {"initial_discovery", "fork_restarted"}
            and state.get("fork_last_change") != evidence):
        queue_notice(state, "antigravity_review", "antigravity_review", now, 0)
    state["fork_last_change"] = evidence


def _diagnostic_freshness(config, *, marked_waiting=0, strict_freshness=False):
    if config is None:
        return 120
    if strict_freshness or marked_waiting > 0:
        return config.quota_freshness
    return max(config.quota_freshness, config.idle_quota_interval + max(config.poll_interval * 4, 60))


def _runtime_diagnostic(
    state, facts, *, config=None, snapshot=None, meter_reasons=None, now=None, strict_freshness=False,
):
    strict_ready = bool(
        facts["status"] == "verified" and facts.get("strict_resume") and not state.get("fork_quarantined")
    )
    strict_unrestricted_ready = bool(strict_ready and facts.get("strict_unrestricted_resume"))
    structured_quota_ready = bool(strict_ready and facts.get("structured_quota"))
    raw_quota_ver = facts.get("structured_quota_version")
    structured_quota_version = (
        raw_quota_ver
        if structured_quota_ready and type(raw_quota_ver) is int and raw_quota_ver > 0
        else (1 if structured_quota_ready else 0)
    )
    tasks = list(state.get("tasks", {}).values())
    agy_tasks = [t for t in tasks if (t.get("session") or {}).get("provider", "antigravity") == "antigravity"]
    marked_waiting = sum(task.get("status") in {"waiting_quota", "ready"} for task in agy_tasks)
    freshness = _diagnostic_freshness(config, marked_waiting=marked_waiting, strict_freshness=strict_freshness)
    policy = config.antigravity_interruption_policy if config is not None else "operator_attested"
    effective_policy = (
        "structured_auto"
        if policy == "structured_auto" and structured_quota_ready
        else "operator_attested"
    )
    effective_snapshot = snapshot if snapshot is not None else state.get("snapshots", {}).get("antigravity:unbound")
    meter_diag = meter_diagnostics_from_snapshot(
        effective_snapshot, meter_reasons=meter_reasons, freshness=freshness, now=now,
    )
    verified_meters = meter_diag["verified_meters"]
    limited_meters = meter_diag["limited_meters"]
    dispatchable = sum(
        1
        for task in agy_tasks
        if task.get("status") == "ready"
        and strict_ready
        and (
            task.get("session", {}).get("permission_mode") != "bypassPermissions"
            or strict_unrestricted_ready
        )
        and (task.get("session", {}).get("scope") or {}).get("meter") in verified_meters
        and (task.get("session", {}).get("scope") or {}).get("meter") not in limited_meters
    )
    antigravity_auto_ready = bool(strict_ready and verified_meters)
    gaps = []
    if not strict_ready:
        gaps.append("antigravity_strict_resume_unavailable")
    if policy == "structured_auto" and not structured_quota_ready:
        gaps.append("antigravity_structured_quota_unavailable")
    if not verified_meters:
        gaps.append(EVIDENCE_GAPS[1])
    return {
        "fork_runtime": facts["status"],
        "fork_version": facts.get("fork_version"),
        "agy_version": facts.get("agy_version"),
        "runtime_change": state.get("fork_last_change", {}).get("kind"),
        "meter_policy": "model_family",
        "strict_resume_ready": strict_ready,
        "strict_unrestricted_ready": strict_unrestricted_ready,
        "structured_quota_ready": structured_quota_ready,
        "structured_quota_version": structured_quota_version,
        "verified_meters": verified_meters,
        "limited_meters": limited_meters,
        "unverified_meters": meter_diag["unverified_meters"],
        "meter_status": meter_diag["meter_status"],
        "marked_waiting_tasks": marked_waiting,
        "dispatchable_tasks": dispatchable,
        "antigravity_auto_ready": antigravity_auto_ready,
        "auto_ready": antigravity_auto_ready,
        "interruption_policy": policy,
        "effective_interruption_policy": effective_policy,
        "evidence_gaps": tuple(gaps),
        "instance_quarantined": bool(state.get("fork_quarantined")),
    }


def _extract_target_step(target):
    if target is None:
        return None
    if isinstance(target.effective_options, dict):
        step = target.effective_options.get("native_step")
        if type(step) is int and step >= 0:
            return step
    if isinstance(target.latest_turn_id, str) and target.latest_turn_id.startswith("agy:"):
        parts = target.latest_turn_id.rsplit(":", 1)
        if len(parts) == 2 and parts[1].isdigit():
            return int(parts[1])
    return None


def _annotate(
    batch,
    runtime,
    *,
    client=None,
    adapter=None,
    facts=None,
    policy="operator_attested",
    freshness=120,
    settle_timeout=2.5,
    settle_interval=0.1,
    sleep=time.sleep,
    monotonic=time.monotonic,
    should_stop=None,
):
    events = []
    mappings = {}
    for event in batch.events:
        session = event.session
        if session.provider != "antigravity":
            events.append(event)
            continue
        if session.app_id not in mappings:
            mappings[session.app_id] = inspect_native(runtime.native_root, session)["mapping"]
        if (
            policy == "structured_auto"
            and client is not None
            and adapter is not None
            and event.kind == "failed"
            and event.coverage_complete
            and event.error_code in {STRUCTURED_QUOTA_ERROR_CODE, STRUCTURED_CREDITS_ERROR_CODE}
            and event.run_id
        ):
            deadline = monotonic() + max(0.0, float(settle_timeout))
            target = None
            target_step = None
            native_code = None
            superseded = False
            while True:
                target = resume_target(client, runtime, session.app_id)
                target_step = _extract_target_step(target)
                if event.native_step is not None and target_step is not None and target_step > event.native_step:
                    superseded = True
                    break
                probe_provider_id = (target.provider_id if target is not None else None) or session.provider_id
                probe_step = event.native_step if event.native_step is not None else target_step
                native_code = (
                    classify_native_turn_error(runtime.native_root, probe_provider_id, probe_step)
                    if probe_provider_id and type(probe_step) is int
                    else "native_turn_arguments_unverified"
                )
                if native_code == "superseded_by_newer_turn":
                    superseded = True
                    break
                still_running = (
                    target is not None
                    and target.archived is False
                    and (
                        target.running is not False
                        or target.background_active is not False
                        or target.settings_reason == "antigravity_native_session_active"
                    )
                )
                step_pending = (
                    target is not None
                    and target.archived is False
                    and event.native_step is not None
                    and (target_step is None or target_step < event.native_step)
                )
                db_pending = (
                    target is not None
                    and target.archived is False
                    and native_code in {"turn_user_step_missing", "turn_error_step_missing"}
                )
                if not (still_running or step_pending or db_pending):
                    break
                if should_stop is not None and should_stop():
                    break
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                sleep(min(max(0.01, float(settle_interval)), remaining))

            if mappings.get(session.app_id) != "matched" and target is not None:
                mappings[session.app_id] = inspect_native(runtime.native_root, target)["mapping"]

            if superseded:
                events.append(
                    replace(
                        event,
                        session=replace(session, settings_verified=False, settings_reason="antigravity_turn_superseded"),
                        error_code="antigravity_turn_superseded",
                        confirmed=False,
                    )
                )
                continue

            if native_code == "non_quota_error":
                events.append(
                    replace(
                        event,
                        session=replace(session, settings_verified=False, settings_reason="antigravity_non_quota_error"),
                        error_code="antigravity_non_quota_error",
                        confirmed=False,
                    )
                )
                continue

            base_session = target if target is not None else session
            provider_id = base_session.provider_id or session.provider_id
            resolved_turn_id = (
                f"agy:{provider_id}:{event.native_step}"
                if provider_id and type(event.native_step) is int
                else (target.latest_turn_id if target is not None and target.latest_turn_id else None)
            )
            expect_credits = event.error_code == STRUCTURED_CREDITS_ERROR_CODE
            is_credits = native_code == STRUCTURED_CREDITS_ERROR_CODE
            code_mismatch = (
                native_code in {STRUCTURED_QUOTA_ERROR_CODE, STRUCTURED_CREDITS_ERROR_CODE}
                and native_code != event.error_code
            )

            def _compute_retry(scoped_snap):
                if scoped_snap is None or scoped_snap.status != "available":
                    return None
                return max(
                    (
                        window.resets_at
                        for window in scoped_snap.windows
                        if window.used_percent is not None
                        and window.used_percent >= 100
                        and window.resets_at is not None
                    ),
                    default=None,
                )

            skip_quota_probe = (
                expect_credits
                or is_credits
                or code_mismatch
                or native_code in {"machine_code_missing", "conflicting_error_codes"}
            )
            now = adapter.clock()
            if (
                not skip_quota_probe
                and (
                    adapter.snapshot is None
                    or adapter.snapshot.status != "observed"
                    or adapter.snapshot.observed_at < event.observed_at
                    or not -1 <= now - adapter.snapshot.observed_at < freshness
                )
            ):
                adapter.snapshot = adapter.read_quota()
            scoped = (
                adapter.read_quota(target.scope)
                if (not skip_quota_probe and target is not None and target.scope is not None)
                else None
            )
            retry_at = _compute_retry(scoped)
            if (
                not skip_quota_probe
                and scoped is not None
                and scoped.status == "available"
                and retry_at is None
                and float(settle_timeout) > 0
                and not (should_stop is not None and should_stop())
            ):
                sleep(min(0.5, float(settle_timeout)))
                adapter.snapshot = adapter.read_quota()
                scoped = adapter.read_quota(target.scope)
                retry_at = _compute_retry(scoped)
            bucket_ids = tuple(window.bucket_id for window in scoped.windows) if scoped is not None else ()

            failure_reason = None
            if target is None:
                failure_reason = "antigravity_app_session_unverified"
            elif target.archived is not False:
                failure_reason = "antigravity_session_archived"
            elif target.running is not False or target.background_active is not False:
                failure_reason = (
                    target.settings_reason
                    if target.settings_reason == "antigravity_native_session_active"
                    else "antigravity_session_still_running"
                )
            elif not resolved_turn_id or target_step is None:
                failure_reason = target.settings_reason or "antigravity_original_turn_unverified"
            elif event.native_step is not None and target_step != event.native_step:
                failure_reason = "antigravity_native_step_mismatch"
            elif event.native_step is None and bool((facts or {}).get("structured_quota")):
                failure_reason = "antigravity_native_step_unverified"
            elif native_code == "machine_code_missing":
                failure_reason = "antigravity_machine_code_missing"
            elif native_code == "conflicting_error_codes":
                failure_reason = "antigravity_conflicting_error_codes"
            elif code_mismatch:
                failure_reason = "antigravity_terminal_code_mismatch"
            elif is_credits:
                failure_reason = STRUCTURED_CREDITS_ERROR_CODE
            elif native_code != STRUCTURED_QUOTA_ERROR_CODE:
                failure_reason = (
                    native_code
                    if str(native_code).startswith("antigravity_")
                    else f"antigravity_{native_code}"
                )
            elif not target.settings_verified:
                failure_reason = target.settings_reason or EVIDENCE_GAPS[2]
            elif target.permission_mode == "bypassPermissions" and not bool(
                (facts or {}).get("strict_unrestricted_resume")
            ):
                failure_reason = "antigravity_strict_unrestricted_unavailable"
            elif not supported_model(client, target):
                failure_reason = "antigravity_model_or_effort_unverified"
            elif scoped is None or scoped.status != "available":
                failure_reason = (scoped.reason if scoped is not None else None) or EVIDENCE_GAPS[1]
            elif retry_at is None:
                failure_reason = "antigravity_quota_window_not_exhausted"

            effective_code = (
                STRUCTURED_CREDITS_ERROR_CODE
                if (is_credits and expect_credits)
                else STRUCTURED_QUOTA_ERROR_CODE
            )
            if failure_reason is None:
                events.append(
                    replace(
                        event,
                        session=target,
                        turn_id=resolved_turn_id,
                        error_code=effective_code,
                        bucket_ids=bucket_ids,
                        retry_at=retry_at,
                        confirmed=True,
                    )
                )
            else:
                events.append(
                    replace(
                        event,
                        session=replace(base_session, settings_verified=False, settings_reason=failure_reason),
                        turn_id=resolved_turn_id,
                        error_code=effective_code,
                        bucket_ids=bucket_ids,
                        retry_at=retry_at,
                        confirmed=True,
                    )
                )
            continue
        reason = mappings[session.app_id]
        diag_code = None
        if (
            policy == "structured_auto"
            and client is not None
            and event.kind == "failed"
            and event.coverage_complete
            and event.error_code is None
            and reason == "matched"
        ):
            target = resume_target(client, runtime, session.app_id)
            target_step = _extract_target_step(target)
            probe_pid = (target.provider_id if target is not None else None) or session.provider_id
            if probe_pid and type(target_step) is int:
                nc = classify_native_turn_error(runtime.native_root, probe_pid, target_step)
                if nc in {"machine_code_missing", "conflicting_error_codes", "non_quota_error"}:
                    diag_code = f"antigravity_{nc}"
                    reason = diag_code
        if reason == "matched":
            reason = EVIDENCE_GAPS[2]
        events.append(
            replace(
                event,
                session=replace(session, settings_reason=reason),
                error_code=diag_code if diag_code is not None else event.error_code,
            )
        )
    batch.discovery["observed_native_mappings"] = dict(Counter(mappings.values()))
    return replace(batch, events=events)


def _fork_codex_diagnostic(
    state: dict,
    facts: dict,
    *,
    config=None,
    binding_status: str | None = None,
    codex_snapshot: dict | QuotaSnapshot | None = None,
    peer_state: dict | None = None,
    peer_coord_on: bool = False,
    peer_conn_ok: bool | None = None,
    now: float | None = None,
    strict_freshness: bool = False,
    authenticated: bool = True,
) -> dict:
    ts = time.time() if now is None else now
    fork_ver = facts.get("fork_version")
    supported = (
        facts.get("status") in {"verified", "fork_process_unavailable"}
        and not state.get("fork_quarantined")
        and _fork_codex_version_supported(fork_ver)
    )
    tasks = [
        t for t in state.get("tasks", {}).values()
        if (t.get("session") or {}).get("provider") == "codex"
    ]
    waiting_count = sum(t.get("status") in {"waiting_quota", "ready"} for t in tasks)
    freshness = _diagnostic_freshness(config, marked_waiting=waiting_count, strict_freshness=strict_freshness)
    effective_bstatus = (
        binding_status
        if binding_status is not None
        else (
            state.get("discovery", {}).get("fork_codex_instance_binding", "unchecked")
            if supported
            else (
                "fork_codex_requires_upgraded_fork"
                if facts.get("status") in {"verified", "fork_process_unavailable"}
                else facts.get("status", "unchecked")
            )
        )
    )
    snap = codex_snapshot if codex_snapshot is not None else _latest_codex_snapshot_dict(state, peer_state or {})
    quota_ok = _valid_codex_quota_snapshot(snap, freshness=freshness, now=ts)
    snap_dict = snap if isinstance(snap, dict) or snap is None else asdict(snap)
    quota_status = snap_dict.get("status") if isinstance(snap_dict, dict) else "unavailable"
    quota_reason = snap_dict.get("reason") if isinstance(snap_dict, dict) else None
    blocking = []
    if not supported:
        blocking.append(
            "fork_quarantined"
            if state.get("fork_quarantined")
            else ("fork_codex_requires_upgraded_fork" if not _fork_codex_version_supported(fork_ver) else str(facts.get("status")))
        )
    if not authenticated:
        blocking.append("antigravity_cloudcli_login_required")
    if supported and effective_bstatus != "verified":
        blocking.append(effective_bstatus)
    if supported and not quota_ok:
        blocking.append(quota_reason or "codex_quota_unverified")
    effective_peer_ok = (
        (
            not peer_coord_on
            or (
                isinstance(peer_state, dict)
                and (peer_state.get("discovery") or {}).get("connection") == "connected"
            )
        )
        if peer_conn_ok is None
        else bool(peer_conn_ok)
    )
    ready = bool(supported and authenticated and effective_bstatus == "verified" and quota_ok)
    dispatchable_count = sum(
        1
        for t in tasks
        if t.get("status") == "ready"
        and ready
        and (not peer_coord_on or (effective_peer_ok and is_verified_peer_baseline(t.get("peer_baseline"))))
    )
    extra_task_blocking: set[str] = set()
    if peer_coord_on:
        if any(
            t.get("status") in {"waiting_quota", "ready"}
            and not is_verified_peer_baseline(t.get("peer_baseline"))
            for t in tasks
        ):
            extra_task_blocking.add("peer_baseline_unverified")
        if not effective_peer_ok and any(t.get("status") == "ready" for t in tasks):
            extra_task_blocking.add("peer_session_state_unverified")
    task_blocking = sorted({
        str(t.get("reason"))
        for t in tasks
        if t.get("status") in {"waiting_quota", "ready"}
        and t.get("reason") not in {None, "", "quota_interruption_confirmed", "quota_still_limited", "quota_and_session_confirmed"}
    } | extra_task_blocking)
    return {
        "supported": bool(_fork_codex_version_supported(fork_ver)),
        "auto_ready": ready,
        "unrestricted_resume_ready": bool(supported and effective_bstatus == "verified"),
        "instance_binding": effective_bstatus,
        "instance_binding_category": describe_binding_status(effective_bstatus),
        "quota_status": quota_status or "unavailable",
        "quota_reason": quota_reason,
        "waiting_tasks": waiting_count,
        "dispatchable_tasks": dispatchable_count,
        "task_blocking_reasons": task_blocking,
        "blocking_reasons": blocking,
    }


def _merge_fork_diagnostics(
    agy_diag: dict,
    codex_diag: dict,
    *,
    authenticated: bool = True,
) -> dict:
    agy_blocking = list(agy_diag.get("evidence_gaps", ()))
    if not authenticated and "antigravity_cloudcli_login_required" not in agy_blocking:
        agy_blocking.insert(0, "antigravity_cloudcli_login_required")
    agy_ready = bool(agy_diag.get("antigravity_auto_ready") and authenticated)
    codex_ready = bool(codex_diag.get("auto_ready") and authenticated)
    overall_ready = (
        bool(agy_ready and codex_ready)
        if codex_diag.get("supported")
        else agy_ready
    )
    return {
        **agy_diag,
        "antigravity_auto_ready": agy_ready,
        "codex_auto_ready": codex_ready,
        "fork_codex_instance_binding": codex_diag["instance_binding"],
        "fork_codex_instance_binding_category": codex_diag["instance_binding_category"],
        "providers": {
            "antigravity": {
                "auto_ready": agy_ready,
                "strict_resume_ready": agy_diag["strict_resume_ready"],
                "strict_unrestricted_ready": agy_diag["strict_unrestricted_ready"],
                "structured_quota_ready": agy_diag["structured_quota_ready"],
                "effective_interruption_policy": agy_diag["effective_interruption_policy"],
                "verified_meters": agy_diag["verified_meters"],
                "limited_meters": agy_diag["limited_meters"],
                "blocking_reasons": agy_blocking,
            },
            "codex": codex_diag,
        },
        "auto_ready": overall_ready,
    }


def observe_fork(config, store, once, mode, stop=None):
    if mode == "resume" and not config.resume_session_ids:
        raise ConfigError("resume_requires_explicit_session_ids")
    stop = stop or Event()
    runtime, public = ForkRuntime(), fork_client(config)
    peer_store = _main_store_for_fork(store) if _fork_peer_coordination_enabled(config, store) else None
    official_binding = build_official_codex_binding(config, instance_only=True)
    fork_codex_binding = build_fork_codex_binding(
        config, fork_root=runtime.root, official_binding=official_binding,
    )
    fork_codex_adapter = build_codex_adapter(config, fork_codex_binding)
    fork_codex_recovery = None
    fork_codex_binding_status = "unchecked"
    next_codex_binding = 0.0
    codex_quota_changed = False
    client = None
    peer_client = None
    peer_source_key = None
    token_generation = None
    next_runtime = 0.0
    quota = _QuotaObserver(config)
    live_notice = mode in {"auto", "resume"} and config.wechat_enabled
    diagnostic = {}
    current_facts = {"status": "unchecked"}

    def _reset_peer_client():
        nonlocal peer_client, peer_source_key
        if peer_client is not None:
            peer_client.close()
            peer_client = None
        peer_source_key = None

    def get_peer_client():
        nonlocal peer_client, peer_source_key
        if peer_store is None:
            _reset_peer_client()
            return None
        try:
            token, token_file = user_credential()
        except (ConfigError, OSError):
            _reset_peer_client()
            return None
        if not token:
            _reset_peer_client()
            return None
        file_gen = _token_file_gen(token_file)
        if token_file is not None and file_gen is None:
            _reset_peer_client()
            return None
        current_key = (token, file_gen)
        if peer_client is None or peer_source_key != current_key:
            _reset_peer_client()
            peer_source_key = current_key

            def _renew_peer(previous, refreshed):
                nonlocal peer_source_key
                if token_file is not None:
                    try:
                        save_token(token_file, refreshed, previous=previous)
                        new_gen = _token_file_gen(token_file)
                        disk_tok, _ = user_credential()
                        if disk_tok == refreshed and new_gen is not None:
                            peer_source_key = (refreshed, new_gen)
                    except (ConfigError, OSError):
                        LOG.warning("官方 CloudCLI JWT 已在内存续期，私有文件更新失败")

            peer_client = CloudCLIClient(
                config.cloudcli_url,
                token=token,
                timeout=config.cloudcli_timeout,
                discovery_interval=config.discovery_interval,
                on_renewal=_renew_peer,
            )
        return peer_client

    def peer_verified_origins():
        if fork_codex_binding.same_verified_account(official_binding):
            return (OFFICIAL_CODEX_ORIGIN,)
        return ()

    def fork_codex_session_guard(session):
        if client is not None and client.is_orchestrated_worker(session.app_id):
            return "fork_orchestrated_worker_excluded"
        if runtime.is_orchestrated_worker(session.app_id):
            return "fork_orchestrated_worker_excluded"
        return None

    try:
        with store.daemon_lock():
            with store.edit() as state:
                state["discovery"].update(instance="antigravity", mode=mode)
            def review_eligible(session):
                return mode != "resume" or session.app_id in config.resume_session_ids

            def agy_dispatch_eligible(session):
                return (
                    session.provider == "antigravity"
                    and review_eligible(session)
                    and (
                        (mode == "resume" and bool(diagnostic.get("strict_resume_ready")))
                        or (mode == "auto" and bool(diagnostic.get("antigravity_auto_ready")))
                    )
                    and (
                        session.permission_mode != "bypassPermissions"
                        or bool(diagnostic.get("strict_unrestricted_ready"))
                    )
                )

            def codex_dispatch_eligible(session):
                return (
                    session.provider == "codex"
                    and review_eligible(session)
                    and (
                        mode == "resume"
                        or (mode == "auto" and fork_codex_binding_status == "verified")
                    )
                )

            def dispatch_eligible(session):
                if session.provider == "codex":
                    return codex_dispatch_eligible(session)
                return (
                    agy_dispatch_eligible(session)
                    and adapter is not None
                    and adapter.snapshot is not None
                    and adapter.snapshot.status == "observed"
                )

            adapter = None

            def resolve_fork_session(app_id: str):
                if client is None:
                    return None
                task_providers = {
                    (t.get("session") or {}).get("provider")
                    for t in store.read()["tasks"].values()
                    if (t.get("session") or {}).get("app_id") == app_id
                }
                if task_providers == {"codex"} and fork_codex_recovery is not None:
                    return fork_codex_recovery.session(app_id)
                if task_providers == {"antigravity"}:
                    return resume_target(client, runtime, app_id)
                loc = client._session_locations.get(app_id)
                if loc and loc[1] == "codex" and fork_codex_recovery is not None:
                    return fork_codex_recovery.session(app_id)
                if loc and loc[1] == "antigravity":
                    return resume_target(client, runtime, app_id)
                base = client.session_state(app_id)
                if base is None:
                    return None
                if base.provider == "codex" and fork_codex_recovery is not None:
                    return fork_codex_recovery.session(app_id)
                return resume_target(client, runtime, app_id)

            scheduler = Scheduler(
                store,
                config,
                {"codex": fork_codex_adapter},
                resolve_fork_session,
                clock=lambda: time.time(),
                manual_review=review_eligible if mode in {"auto", "resume"} else None,
                peer_store=peer_store,
                peer_reconcile=(
                    (
                        lambda original, baseline, *, peer_has_history=False: reconcile_peer_codex_session_with_baseline(
                            get_peer_client,
                            original,
                            baseline,
                            peer_has_history=peer_has_history,
                            created_on_peer=bool(
                                fork_codex_recovery is not None
                                and fork_codex_recovery.created_on_peer(original)
                            ),
                            origin_verified_self=bool(
                                fork_codex_recovery is not None
                                and fork_codex_recovery.created_on_self(original)
                            ),
                        )
                    )
                    if peer_store is not None
                    else None
                ),
                peer_baseline_capture=(
                    (lambda cand: capture_peer_codex_baseline(get_peer_client, cand))
                    if peer_store is not None
                    else None
                ),
            )
            if mode == "auto":
                scheduler.start_auto()
            scheduler.cap_waiting_checks()
            scheduler.recover_simulated_claims()

            while not stop.is_set():
                pending_replay = False
                now = time.monotonic()
                if now >= next_runtime:
                    facts = runtime.inspect(public)
                    # Read peer_store BEFORE acquiring store.edit() so two state.lock fds never nest.
                    peer_state_snap = peer_store.read() if peer_store is not None else None
                    with store.edit() as state:
                        change = record_runtime(state, facts, time.time(), live_notice=live_notice)
                        current_facts = (
                            {
                                **facts,
                                "strict_resume": False,
                                "strict_unrestricted_resume": False,
                                "structured_quota": False,
                                "structured_quota_version": 0,
                            }
                            if change == "fork_restart_required"
                            else facts
                        )
                        agy_diag = _runtime_diagnostic(state, current_facts, config=config, now=time.time())
                        if not _fork_codex_version_supported(current_facts.get("fork_version")):
                            fork_codex_binding_status = (
                                "fork_codex_requires_upgraded_fork"
                                if current_facts.get("status") in {"verified", "fork_process_unavailable"}
                                else current_facts.get("status", "unchecked")
                            )
                        codex_diag = _fork_codex_diagnostic(
                            state,
                            current_facts,
                            config=config,
                            binding_status=fork_codex_binding_status if fork_codex_binding_status != "unchecked" else None,
                            peer_state=peer_state_snap,
                            peer_coord_on=peer_store is not None,
                            now=time.time(),
                        )
                        diagnostic = _merge_fork_diagnostics(agy_diag, codex_diag)
                    next_runtime = now + min(config.idle_quota_interval, 60)
                    if change != "verified":
                        next_codex_binding = 0.0
                    if change not in {"verified", "fork_process_unavailable"}:
                        quota.invalidate()
                        with store.edit() as state:
                            state["discovery"]["quota_refresh_pending"] = True
                        if client:
                            client.close()
                        client = None
                if (
                    _fork_codex_version_supported(current_facts.get("fork_version"))
                    and current_facts.get("status") == "verified"
                    and not diagnostic.get("instance_quarantined")
                    and now >= next_codex_binding
                ):
                    fork_codex_binding_status, refreshed_at = fork_codex_binding.check_instance(
                        refresh_timeout=config.quota_timeout if mode == "auto" else None,
                        persist=mode == "auto",
                    )
                    with store.edit() as state:
                        disc = state["discovery"]
                        refreshed = (
                            mode == "auto"
                            and refreshed_at is not None
                            and refreshed_at != state.get("fork_codex_binding_refreshed_at")
                            and state.get("fork_codex_binding_refreshed_at") is not None
                        )
                        if fork_codex_binding_status == "verified":
                            state["fork_codex_binding_refreshed_at"] = (
                                refreshed_at or state.get("fork_codex_binding_refreshed_at") or time.time()
                            )
                            state.pop("fork_codex_binding_alert", None)
                            state["notification_outbox"].get("fork_codex_binding", {}).pop("pending", None)
                        elif (
                            mode == "auto"
                            and live_notice
                            and state.get("fork_codex_binding_alert") != fork_codex_binding_status
                        ):
                            state["fork_codex_binding_alert"] = fork_codex_binding_status
                            queue_notice(
                                state, "fork_codex_binding", "fork_codex_binding",
                                time.time(), config.notification_delay,
                            )
                        if refreshed and live_notice:
                            queue_notice(
                                state, "fork_codex_binding_refreshed", "fork_codex_binding_refreshed",
                                refreshed_at, 0,
                            )
                        disc["fork_codex_instance_binding"] = fork_codex_binding_status
                    if refreshed:
                        fork_codex_adapter.watch_quota(False)
                    next_codex_binding = now + min(config.idle_quota_interval, 60)
                try:
                    # An exact known layout can still be observed from an isolated
                    # process namespace. The missing process evidence stays visible.
                    if (diagnostic["fork_runtime"] not in {"verified", "fork_process_unavailable"}
                            or diagnostic["instance_quarantined"]):
                        raise CloudCLIError("antigravity_instance_unverified")
                    if not ANTIGRAVITY_TOKEN_FILE.exists() and not ANTIGRAVITY_TOKEN_FILE.is_symlink():
                        raise CloudCLIError("antigravity_cloudcli_login_required")
                    generation = _token_file_gen(ANTIGRAVITY_TOKEN_FILE)
                    if generation is None:
                        raise ConfigError("antigravity_credential_file_permissions")
                    if client is not None and token_generation != generation:
                        try:
                            disk_token = credential(
                                "CLOUDCLI_ANTIGRAVITY_USER_TOKEN",
                                default_file=ANTIGRAVITY_TOKEN_FILE,
                                use_environment=False,
                            )
                        except ConfigError:
                            disk_token = None
                        if disk_token is not None and getattr(client, "_user_token", None) == disk_token:
                            token_generation = generation
                    if client is None or token_generation != generation:
                        prev_awaiting = (
                            dict(fork_codex_recovery.awaiting_terminal)
                            if fork_codex_recovery is not None
                            else {}
                        )
                        if client:
                            client.close()
                        try:
                            client = fork_client(
                                config,
                                authenticated=True,
                                exclude_session=runtime.is_orchestrated_worker,
                            )
                        except TypeError:
                            client = fork_client(config, authenticated=True)
                        token_generation = generation
                        adapter = AntigravityAdapter(
                            client,
                            clock=lambda: time.time(),
                            interruption_policy=config.antigravity_interruption_policy,
                        )
                        fork_codex_recovery = CodexRecovery(
                            client,
                            Path(config.codex_auth_file).expanduser(),
                            fork_codex_binding,
                            clock=lambda: time.time(),
                            allowed_origins=(FORK_CODEX_ORIGIN,),
                            peer_origins_provider=peer_verified_origins,
                            session_guard=fork_codex_session_guard,
                        )
                        fork_codex_recovery.awaiting_terminal.update(prev_awaiting)
                        scheduler.adapters["antigravity"] = adapter
                        scheduler.adapters["codex"] = fork_codex_adapter
                        quota.invalidate()
                    effective_policy = diagnostic.get(
                        "effective_interruption_policy", "operator_attested",
                    )
                    adapter.interruption_policy = effective_policy
                    batch = client.poll(store.read()["cursors"])
                    pending_replay = any(
                        isinstance(row, dict) and row.get("completed_replay")
                        for row in batch.cursors.get("runs", {}).values()
                    )
                    strict_live = mode in {"auto", "resume"} and diagnostic["strict_resume_ready"]
                    codex_live = mode == "resume" or (mode == "auto" and fork_codex_binding_status == "verified")
                    any_live = (strict_live and diagnostic.get("antigravity_auto_ready")) or codex_live
                    batch.discovery.update(
                        diagnostic,
                        instance="antigravity",
                        mode=mode,
                        effective_mode=mode if any_live or mode == "dry-run" else "observe",
                        quota_refresh_pending=quota.next_read == 0,
                    )
                    annotated = _annotate(
                        batch,
                        runtime,
                        client=client,
                        adapter=adapter,
                        facts=current_facts,
                        policy=effective_policy,
                        freshness=config.quota_freshness,
                        should_stop=stop.is_set,
                    )
                    if fork_codex_recovery is not None and _fork_codex_version_supported(
                        current_facts.get("fork_version")
                    ):
                        annotated = fork_codex_recovery.enrich(annotated)
                    if any(
                        item.confirmed and item.error_code == STRUCTURED_QUOTA_ERROR_CODE
                        for item in annotated.events
                    ):
                        quota.invalidate()
                    scheduler.record_observations(annotated)
                    if not stop.is_set():
                        def confirm_fork_dispatch(original, claimed_at, message):
                            if original.provider == "codex" and fork_codex_recovery is not None:
                                return fork_codex_recovery.confirm(original, claimed_at, message)
                            return confirm_resume(client, runtime, original, claimed_at, message)

                        scheduler.confirm_dispatches(confirm_fork_dispatch, stop.is_set)
                        due = (
                            scheduler.next_quota_check("antigravity", eligible=agy_dispatch_eligible)
                            if strict_live or mode == "dry-run"
                            else None
                        )
                        snapshot = quota.poll(store, once=once, due=due)
                        if snapshot is not None:
                            adapter.snapshot = snapshot
                            adapter._meter_reasons = dict(quota.last_meter_reasons)
                            if strict_live or mode == "dry-run":
                                scheduler.tick(
                                    stop.is_set,
                                    quota_changed="antigravity",
                                    eligible=lambda s: s.provider == "antigravity" and review_eligible(s),
                                )
                        if _fork_codex_version_supported(current_facts.get("fork_version")):
                            if not once:
                                fork_codex_adapter.watch_quota(
                                    scheduler.next_quota_check("codex", eligible=codex_dispatch_eligible) is not None
                                )
                                codex_quota_changed = codex_quota_changed or fork_codex_adapter.wait_for_quota_change(
                                    0, stop,
                                )
                            if codex_live or mode == "dry-run":
                                scheduler.tick(
                                    stop.is_set,
                                    quota_changed="codex" if codex_quota_changed else None,
                                    eligible=lambda s: s.provider == "codex" and review_eligible(s),
                                )
                            codex_quota_changed = False
                        now_ts = time.time()
                        curr_state = store.read()
                        agy_diag = _runtime_diagnostic(
                            curr_state,
                            current_facts,
                            config=config,
                            snapshot=adapter.snapshot,
                            meter_reasons=adapter._meter_reasons,
                            now=now_ts,
                        )
                        codex_diag = _fork_codex_diagnostic(
                            curr_state,
                            current_facts,
                            config=config,
                            binding_status=fork_codex_binding_status if fork_codex_binding_status != "unchecked" else None,
                            peer_state=peer_store.read() if peer_store is not None else None,
                            peer_coord_on=peer_store is not None,
                            now=now_ts,
                        )
                        diagnostic = _merge_fork_diagnostics(agy_diag, codex_diag)
                        any_live = (strict_live and diagnostic.get("antigravity_auto_ready")) or codex_live
                        dispatched = None
                        if any_live and not stop.is_set():
                            def send_fork_resume(original, text):
                                if original.provider == "codex":
                                    return client.send_resume(
                                        original,
                                        text,
                                        verify_turn=(
                                            fork_codex_recovery.verify_turn
                                            if fork_codex_recovery is not None
                                            else None
                                        ),
                                    )
                                return send_resume(
                                    client, runtime, public, current_facts, original, text, config.cloudcli_timeout,
                                )

                            dispatched = scheduler.dispatch_next(dispatch_eligible, send_fork_resume)
                        if (
                            mode != "resume"
                            and not dispatched
                            and not stop.is_set()
                            and _fork_codex_version_supported(current_facts.get("fork_version"))
                            and fork_codex_binding_status == "verified"
                        ):
                            peer_snap = _latest_codex_snapshot_dict(
                                store.read(), peer_store.read() if peer_store is not None else {},
                            )
                            if not _valid_codex_quota_snapshot(
                                peer_snap, freshness=config.idle_quota_interval, now=time.time(),
                            ):
                                scheduler.refresh_unbound("codex")
                        now_ts = time.time()
                        curr_state = store.read()
                        agy_diag = _runtime_diagnostic(
                            curr_state,
                            current_facts,
                            config=config,
                            snapshot=adapter.snapshot,
                            meter_reasons=adapter._meter_reasons,
                            now=now_ts,
                        )
                        codex_diag = _fork_codex_diagnostic(
                            curr_state,
                            current_facts,
                            config=config,
                            binding_status=fork_codex_binding_status if fork_codex_binding_status != "unchecked" else None,
                            peer_state=peer_store.read() if peer_store is not None else None,
                            peer_coord_on=peer_store is not None,
                            now=now_ts,
                        )
                        diagnostic = _merge_fork_diagnostics(agy_diag, codex_diag)
                        any_live = (strict_live and diagnostic.get("antigravity_auto_ready")) or (
                            codex_live and diagnostic.get("codex_auto_ready")
                        )
                        with store.edit() as state:
                            state["discovery"].update(
                                diagnostic,
                                instance="antigravity",
                                mode=mode,
                                effective_mode=mode if any_live or mode == "dry-run" else "observe",
                                quota_refresh_pending=quota.next_read == 0,
                            )
                except (CloudCLIError, ConfigError, OSError) as error:
                    pending_replay = False
                    reason = str(error) if isinstance(error, (CloudCLIError, ConfigError)) else "antigravity_io_unavailable"
                    with store.edit() as state:
                        state["discovery"].pop("account_scope", None)
                        state["discovery"].update(diagnostic, instance="antigravity", mode=mode,
                                                  effective_mode="observe", connection=reason, auto_ready=False)
                        if (live_notice and getattr(error, "status", None) in {401, 403}
                                and not state.get("fork_auth_alert")):
                            queue_notice(state, "antigravity_authentication", "antigravity_authentication",
                                         time.time(), 0)
                            state["fork_auth_alert"] = True
                else:
                    if store.read().get("fork_auth_alert"):
                        with store.edit() as state:
                            state.pop("fork_auth_alert", None)
                if not stop.is_set():
                    deliver_due(store, _send_notice if live_notice else log_notice, time.time(),
                                config.notification_attempts, config.notification_retry, config.timezone,
                                live=live_notice)
                if once:
                    break
                next_codex_due = scheduler.next_quota_check("codex", eligible=codex_dispatch_eligible)
                wait_delay = min(config.poll_interval, 0.25) if pending_replay else config.poll_interval
                if next_codex_due is not None:
                    wait_delay = min(wait_delay, max(0.0, next_codex_due - time.time()))
                if (
                    _fork_codex_version_supported(current_facts.get("fork_version"))
                    and next_codex_due is not None
                    and not pending_replay
                ):
                    fork_codex_adapter.watch_quota(True)
                    codex_quota_changed = fork_codex_adapter.wait_for_quota_change(wait_delay, stop)
                else:
                    fork_codex_adapter.watch_quota(False)
                    stop.wait(wait_delay)
    finally:
        fork_codex_adapter.watch_quota(False)
        public.close()
        if client:
            client.close()
        if peer_client:
            peer_client.close()


def _send_notice(content):
    if "Provider：codex" in content or "Fork Codex" in content:
        title = (
            "CloudCLIAutoResume · Fork"
            if "antigravity" in content
            else "CloudCLIAutoResume · Fork Codex"
        )
        return send_wechat(title, content)
    return send_wechat("CloudCLIAutoResume · Antigravity", content)


def _mark_target_error(client, runtime, facts, app_id, step=None):
    current = resume_target(client, runtime, app_id)
    if current is None:
        return None, "antigravity_app_session_unverified"
    if current.archived is not False:
        return current, "antigravity_session_archived"
    if current.running is not False or current.background_active is not False:
        return current, "antigravity_session_still_running"
    if not current.settings_verified:
        return current, current.settings_reason or "antigravity_original_turn_or_settings_unverified"
    if step is not None and current.effective_options.get("native_step") != step:
        return current, "antigravity_native_step_mismatch_turn_or_settings_unverified"
    if current.permission_mode == "bypassPermissions" and not facts.get("strict_unrestricted_resume"):
        return current, "antigravity_strict_unrestricted_unavailable"
    if not supported_model(client, current):
        return current, "antigravity_model_or_effort_unverified"
    return current, None


def _startup_wait_budget(config):
    if config is None:
        return 5.0
    return min(max(float(config.cloudcli_timeout), 1.0), 8.0)


def mark_interruption(config, store, app_id, step):
    runtime, public, client = ForkRuntime(), fork_client(config), fork_client(config, authenticated=True)
    try:
        facts = runtime.inspect(public, startup_wait=_startup_wait_budget(config))
        if facts["status"] != "verified":
            raise ConfigError("antigravity_fork_instance_unverified")
        user = client._authenticated_user()
        current, target_error = _mark_target_error(client, runtime, facts, app_id, step)
        if target_error is not None:
            raise ConfigError(target_error)
        adapter = AntigravityAdapter(
            client, interruption_policy=config.antigravity_interruption_policy,
        )
        adapter.snapshot = adapter.read_quota()
        scoped = adapter.read_quota(current.scope)
        if scoped.status != "available":
            raise ConfigError(scoped.reason or "antigravity_meter_unverified")
        event = RunEvent(
            current, "failed", time.time(), run_id=current.latest_turn_id, turn_id=current.latest_turn_id,
            coverage_complete=True, error_code="operator_attested_quota",
            bucket_ids=tuple(window.bucket_id for window in scoped.windows), confirmed=True,
        )
        if resume_target(client, runtime, app_id) != current:
            raise ConfigError("antigravity_original_turn_changed")
        scheduler = Scheduler(store, config, {"antigravity": adapter}, lambda _: current)
        with store.edit() as state:
            baseline = state.get("fork_runtime")
            cursors = state["cursors"]
            if ((baseline and baseline["identity"] != facts["identity"]) or state.get("fork_quarantined")
                    or (cursors and (cursors.get("origin"), cursors.get("user_id")) != (FORK_URL, user))):
                raise ConfigError("antigravity_instance_or_web_user_changed")
            if baseline is None:
                record_runtime(state, facts, time.time())
            def _blocks_manual_mark(existing):
                if existing.get("turn_id") != event.turn_id:
                    return False
                if (existing.get("interruption") or {}).get("source") == "operator_attested":
                    return True
                if existing.get("dispatch") is not None or existing.get("resumed_at") is not None:
                    return True
                if existing.get("status") == "observed":
                    return False
                if existing.get("status") == "needs_attention" and existing.get("failure_stage") == "pre_queue":
                    return False
                return True

            if any(_blocks_manual_mark(task) for task in state["tasks"].values()):
                raise ConfigError("antigravity_turn_already_marked")
            task = scheduler.record_manual_interruption(state, event)
            if task is None:
                raise ConfigError("antigravity_turn_already_marked")
            return task["task_id"]
    finally:
        public.close()
        client.close()


class _QuotaObserver:
    """Keep the fork's slower read-only quota call off its WebSocket poll loop."""

    def __init__(self, config):
        self.config = config
        self.generation = self.failures = 0
        self.next_read = 0
        self.result = None
        self.last_meter_reasons = {}

    def invalidate(self):
        self.generation += 1
        self.next_read = 0
        self.last_meter_reasons = {}

    def _read(self, result, generation):
        client = None
        meter_reasons = {}
        try:
            client = fork_client(self.config, authenticated=True)
            temp_adapter = AntigravityAdapter(client)
            snapshot = temp_adapter.read_quota()
            meter_reasons = dict(temp_adapter._meter_reasons)
        except (CloudCLIError, ConfigError, OSError):
            snapshot = None
        finally:
            if client:
                client.close()
        result.put((generation, snapshot, meter_reasons))

    def poll(self, store, *, once, due=None):
        if self.result is None and (time.monotonic() >= self.next_read or (due is not None and due <= time.time())):
            self.result = Queue(maxsize=1)
            arguments = (self.result, self.generation)
            if once:
                self._read(*arguments)
            else:
                Thread(target=self._read, args=arguments, name="antigravity-quota", daemon=True).start()
        if self.result is None:
            return
        try:
            generation, snapshot, meter_reasons = self.result.get_nowait()
        except Empty:
            return
        self.result = None
        if generation != self.generation:
            return
        self.last_meter_reasons = meter_reasons
        if snapshot is not None:
            with store.edit() as state:
                state["snapshots"][scope_key("antigravity", None)] = asdict(snapshot)
                state["discovery"]["quota_refresh_pending"] = False
        if snapshot is not None and snapshot.status == "observed":
            self.failures = 0
            delay = self.config.idle_quota_interval
        else:
            self.failures += 1
            exponent = min(self.failures - 1, self.config.max_checks - 1, 30)
            delay = min(self.config.retry_base * 2 ** exponent, self.config.retry_max)
        self.next_read = time.monotonic() + delay
        if snapshot is None:
            snapshot = QuotaSnapshot("antigravity", None, time.time(), "unknown",
                                     reason="antigravity_quota_unavailable")
        return snapshot


def fork_worker(config, store, once, mode, stop):
    try:
        observe_fork(config, store, once, mode, stop)
    except (CloudCLIError, ConfigError, OSError, StateError) as error:
        LOG.error("Antigravity 观察暂停 [%s]", type(error).__name__)


def _daemon_mode_info(config, store, state, *, live_ready=None):
    parent_active = bool(config.antigravity_enabled) and StateStore(store.directory.parent).is_daemon_running()
    daemon_active = store.is_daemon_running() or parent_active
    discovery = state.get("discovery", {})
    last_mode = discovery.get("effective_mode") or discovery.get("mode")
    daemon_mode = (discovery.get("mode") or config.mode) if daemon_active else None
    if not daemon_active or daemon_mode is None:
        effective_mode = "observe"
    elif daemon_mode == "dry-run":
        effective_mode = "dry-run"
    elif daemon_mode in {"auto", "resume"}:
        if live_ready is not None:
            effective_mode = daemon_mode if live_ready else "observe"
        else:
            effective_mode = discovery.get("effective_mode") or "observe"
    else:
        effective_mode = "observe"
    return {
        "check_mode": "read_only",
        "configured_mode": config.mode,
        "daemon_active": daemon_active,
        "daemon_mode": daemon_mode,
        "last_observed_mode": last_mode,
        "effective_mode": effective_mode,
    }


def build_three_scenarios_summary(
    config,
    main_store: StateStore,
    f_store: StateStore,
    *,
    prod_binding_status: str | None = None,
    prod_quota: dict | QuotaSnapshot | None = None,
    prod_authenticated: bool | None = None,
    prod_connection: str | None = None,
    fork_diag: dict | None = None,
    now: float | None = None,
    strict_freshness: bool = False,
) -> dict:
    ts = time.time() if now is None else now
    main_state = main_store.read()
    fork_state = f_store.read()
    main_disc = main_state.get("discovery", {})
    fork_disc = fork_state.get("discovery", {})

    # 1. Official CloudCLI (3001) Codex
    prod_tasks = [
        t for t in main_state.get("tasks", {}).values()
        if (t.get("session") or {}).get("provider") == "codex"
    ]
    prod_waiting = sum(t.get("status") in {"waiting_quota", "ready"} for t in prod_tasks)
    prod_freshness = _diagnostic_freshness(
        config,
        marked_waiting=prod_waiting,
        strict_freshness=bool(strict_freshness and prod_quota is not None),
    )
    p_bstatus = prod_binding_status
    if p_bstatus is None:
        if config is not None:
            p_bstatus = build_official_codex_binding(config, instance_only=True).instance_status()
        else:
            p_bstatus = main_disc.get("codex_instance_binding", "unchecked")
    p_snap = prod_quota if prod_quota is not None else _latest_codex_snapshot_dict(main_state)
    p_quota_ok = _valid_codex_quota_snapshot(p_snap, freshness=prod_freshness, now=ts)
    p_snap_dict = p_snap if isinstance(p_snap, dict) or p_snap is None else asdict(p_snap)
    p_conn_ok = (
        prod_authenticated is True
        if prod_authenticated is not None
        else main_disc.get("connection") == "connected"
    )
    raw_prod_conn = prod_connection if prod_connection is not None else main_disc.get("connection")
    prod_blocking = []
    if not p_conn_ok:
        prod_blocking.append(
            str(raw_prod_conn)
            if (raw_prod_conn and raw_prod_conn != "connected")
            else "cloudcli_unauthenticated"
        )
    if p_bstatus != "verified":
        prod_blocking.append(p_bstatus)
    if not p_quota_ok:
        prod_blocking.append((p_snap_dict or {}).get("reason") or "codex_quota_unverified")
    prod_ready = bool(p_conn_ok and p_bstatus == "verified" and p_quota_ok)

    peer_coord_prod = bool(config is not None and config.antigravity_enabled)
    peer_coord_fork = _fork_peer_coordination_enabled(config, f_store)

    # 2 & 3. Fork (3102) Codex and Antigravity
    if fork_diag is not None:
        f_providers = fork_diag.get("providers") or {}
        f_codex = f_providers.get("codex") or {}
        f_agy = f_providers.get("antigravity") or {}
        fork_codex_ready = bool(f_codex.get("auto_ready"))
        fork_codex_binding = f_codex.get("instance_binding", "unchecked")
        fork_codex_unrestricted = bool(f_codex.get("unrestricted_resume_ready"))
        fork_codex_quota = f_codex.get("quota_status", "unavailable")
        fork_codex_blocking = list(f_codex.get("blocking_reasons", ()))
        fork_agy_ready = bool(f_agy.get("auto_ready"))
        fork_agy_unrestricted = bool(f_agy.get("strict_unrestricted_ready"))
        fork_agy_blocking = list(f_agy.get("blocking_reasons", ()))
        fork_runtime_status = fork_diag.get("fork_runtime", "unchecked")
        fork_agy_policy = fork_diag.get("effective_interruption_policy", "operator_attested")
        fork_agy_meters = list(fork_diag.get("verified_meters", ()))
        fork_agy_limited_meters = list(fork_diag.get("limited_meters", ()))
    else:
        f_runtime = fork_disc.get("fork_runtime", "unchecked")
        f_ver = fork_disc.get("fork_version")
        f_facts = {
            "status": f_runtime,
            "fork_version": f_ver,
            "agy_version": fork_disc.get("agy_version"),
            "strict_resume": bool(fork_disc.get("strict_resume_ready")),
            "strict_unrestricted_resume": bool(fork_disc.get("strict_unrestricted_ready")),
            "structured_quota": bool(fork_disc.get("structured_quota_ready")),
            "structured_quota_version": fork_disc.get("structured_quota_version", 0),
        }
        fork_conn = fork_disc.get("connection")
        fork_auth_ok = _has_valid_private_token_file(ANTIGRAVITY_TOKEN_FILE) and fork_conn == "connected"
        agy_d = _runtime_diagnostic(fork_state, f_facts, config=config, now=ts, strict_freshness=False)
        f_bstatus = None
        if config is not None and _fork_codex_version_supported(f_ver):
            f_bstatus = build_fork_codex_binding(config).instance_status()
        codex_d = _fork_codex_diagnostic(
            fork_state,
            f_facts,
            config=config,
            binding_status=f_bstatus,
            peer_state=main_state if peer_coord_fork else None,
            peer_coord_on=peer_coord_fork,
            peer_conn_ok=p_conn_ok,
            now=ts,
            strict_freshness=False,
            authenticated=fork_auth_ok,
        )
        merged = _merge_fork_diagnostics(agy_d, codex_d, authenticated=fork_auth_ok)
        if not fork_auth_ok and fork_conn and fork_conn != "connected":
            for p_entry in merged["providers"].values():
                reasons = p_entry["blocking_reasons"]
                if fork_conn not in reasons:
                    reasons.insert(0, str(fork_conn))
        f_codex = merged["providers"]["codex"]
        f_agy = merged["providers"]["antigravity"]
        fork_codex_ready = bool(f_codex["auto_ready"])
        fork_codex_binding = f_codex["instance_binding"]
        fork_codex_unrestricted = bool(f_codex["unrestricted_resume_ready"])
        fork_codex_quota = f_codex["quota_status"]
        fork_codex_blocking = list(f_codex["blocking_reasons"])
        fork_agy_ready = bool(f_agy["auto_ready"])
        fork_agy_unrestricted = bool(f_agy["strict_unrestricted_ready"])
        fork_agy_blocking = list(f_agy["blocking_reasons"])
        fork_runtime_status = merged["fork_runtime"]
        fork_agy_policy = merged["effective_interruption_policy"]
        fork_agy_meters = list(merged["verified_meters"])
        fork_agy_limited_meters = list(merged["limited_meters"])

    fork_codex_tasks = [
        t for t in fork_state.get("tasks", {}).values()
        if (t.get("session") or {}).get("provider") == "codex"
    ]
    fork_agy_tasks = [
        t for t in fork_state.get("tasks", {}).values()
        if (t.get("session") or {}).get("provider", "antigravity") == "antigravity"
    ]

    fork_conn_healthy = _has_valid_private_token_file(ANTIGRAVITY_TOKEN_FILE) and (
        (fork_diag is not None and (fork_diag.get("cloudcli") or {}).get("authenticated") is True)
        or (fork_diag is None and fork_disc.get("connection") == "connected")
    )

    def _counts(
        rows,
        *,
        scenario_ready: bool,
        peer_coord: bool = False,
        peer_healthy: bool = True,
        is_agy: bool = False,
    ):
        rf = sum(
            t["status"] == "needs_attention"
            and (t.get("failure_stage") == "resume_failed" or t.get("dispatch") is not None)
            for t in rows
        )
        na = sum(t["status"] == "needs_attention" for t in rows) - rf
        ready_count = sum(t["status"] == "ready" for t in rows)
        if is_agy:
            dispatchable = sum(
                1
                for t in rows
                if t["status"] == "ready"
                and scenario_ready
                and (
                    (t.get("session") or {}).get("permission_mode") != "bypassPermissions"
                    or fork_agy_unrestricted
                )
                and ((t.get("session") or {}).get("scope") or {}).get("meter") in fork_agy_meters
                and ((t.get("session") or {}).get("scope") or {}).get("meter") not in fork_agy_limited_meters
            )
        else:
            dispatchable = sum(
                1
                for t in rows
                if t["status"] == "ready"
                and scenario_ready
                and (not peer_coord or (peer_healthy and is_verified_peer_baseline(t.get("peer_baseline"))))
            )
        extra_blocking: set[str] = set()
        if peer_coord:
            if any(
                t["status"] in {"waiting_quota", "ready"}
                and not is_verified_peer_baseline(t.get("peer_baseline"))
                for t in rows
            ):
                extra_blocking.add("peer_baseline_unverified")
            if not peer_healthy and any(t["status"] == "ready" for t in rows):
                extra_blocking.add("peer_session_state_unverified")
        task_blocking = sorted({
            str(t.get("reason"))
            for t in rows
            if t["status"] in {"waiting_quota", "ready"}
            and t.get("reason") not in {None, "", "quota_interruption_confirmed", "quota_still_limited", "quota_and_session_confirmed"}
        } | extra_blocking)
        return {
            "waiting": sum(t["status"] == "waiting_quota" for t in rows),
            "ready": ready_count,
            "dispatchable": dispatchable,
            "dispatching": sum(t["status"] in {"dispatching", "accepted"} for t in rows),
            "resumed": sum(t["status"] == "resumed" for t in rows),
            "resume_failed": rf,
            "needs_attention": na,
            "observed": sum(t["status"] == "observed" for t in rows),
            "task_blocking_reasons": task_blocking,
        }

    return {
        "production_codex": {
            "origin": config.cloudcli_url if config is not None else "http://127.0.0.1:3001",
            "instance": "production",
            "provider": "codex",
            "auto_ready": prod_ready,
            "unrestricted_resume_ready": p_bstatus == "verified",
            "instance_binding": p_bstatus,
            "instance_binding_category": describe_binding_status(p_bstatus),
            "quota_status": (p_snap_dict or {}).get("status", "unavailable"),
            "peer_coordination": "enabled" if peer_coord_prod else PEER_COORDINATION_DISABLED,
            "blocking_reasons": prod_blocking,
            "tasks": _counts(
                prod_tasks,
                scenario_ready=prod_ready,
                peer_coord=peer_coord_prod,
                peer_healthy=fork_conn_healthy,
            ),
        },
        "fork_codex": {
            "origin": FORK_URL,
            "instance": "antigravity",
            "provider": "codex",
            "auto_ready": fork_codex_ready,
            "unrestricted_resume_ready": fork_codex_unrestricted,
            "fork_runtime": fork_runtime_status,
            "instance_binding": fork_codex_binding,
            "instance_binding_category": describe_binding_status(fork_codex_binding),
            "quota_status": fork_codex_quota,
            "peer_coordination": "enabled" if peer_coord_fork else PEER_COORDINATION_DISABLED,
            "blocking_reasons": fork_codex_blocking,
            "tasks": _counts(
                fork_codex_tasks,
                scenario_ready=fork_codex_ready,
                peer_coord=peer_coord_fork,
                peer_healthy=p_conn_ok,
            ),
        },
        "fork_antigravity": {
            "origin": FORK_URL,
            "instance": "antigravity",
            "provider": "antigravity",
            "auto_ready": fork_agy_ready,
            "unrestricted_resume_ready": fork_agy_unrestricted,
            "fork_runtime": fork_runtime_status,
            "effective_interruption_policy": fork_agy_policy,
            "verified_meters": fork_agy_meters,
            "blocking_reasons": fork_agy_blocking,
            "tasks": _counts(fork_agy_tasks, scenario_ready=fork_agy_ready, is_agy=True),
        },
    }


def check_fork(config, store, query_quota, session_id=None, *, startup_wait=None):
    runtime, public = ForkRuntime(), fork_client(config)
    main_store = _main_store_for_fork(store)
    peer_coord_on = _fork_peer_coordination_enabled(config, store)
    peer_store = main_store if peer_coord_on else None
    official_binding = build_official_codex_binding(config, instance_only=True)
    fork_codex_binding = build_fork_codex_binding(
        config, fork_root=runtime.root, official_binding=official_binding,
    )
    client = None
    wait_budget = _startup_wait_budget(config) if startup_wait is None else max(0.0, float(startup_wait))
    state = store.read()
    peer_state = peer_store.read() if peer_store is not None else {}
    mode_info = _daemon_mode_info(config, store, state)
    cached_snapshot = state.get("snapshots", {}).get("antigravity:unbound")
    cached_observed_at = cached_snapshot.get("observed_at") if isinstance(cached_snapshot, dict) else None
    result = {
        "instance": "antigravity",
        "origin": FORK_URL,
        **mode_info,
        "quota_source": "cached_state" if cached_snapshot is not None else "none",
        "quota_observed_at": cached_observed_at,
        "auto_ready": False,
    }
    try:
        facts = runtime.inspect(public, startup_wait=wait_budget)
        state = store.read()
        peer_state = peer_store.read() if peer_store is not None else {}
        cached_snapshot = state.get("snapshots", {}).get("antigravity:unbound")
        cached_observed_at = cached_snapshot.get("observed_at") if isinstance(cached_snapshot, dict) else None
        if record_runtime(state, facts, time.time()) == "fork_restart_required":
            facts = {
                **facts,
                "strict_resume": False,
                "strict_unrestricted_resume": False,
                "structured_quota": False,
                "structured_quota_version": 0,
            }
        now_ts = time.time()
        token_ok = _has_valid_private_token_file(ANTIGRAVITY_TOKEN_FILE)
        agy_diag = _runtime_diagnostic(state, facts, config=config, now=now_ts)
        fork_codex_supported = _fork_codex_version_supported(facts.get("fork_version"))
        fork_bstatus = None
        if fork_codex_supported and facts["status"] == "verified" and not agy_diag["instance_quarantined"]:
            fork_bstatus, _ = fork_codex_binding.check_instance(
                refresh_timeout=config.quota_timeout if query_quota else None,
                persist=False,
            )
        codex_diag = _fork_codex_diagnostic(
            state,
            facts,
            config=config,
            binding_status=fork_bstatus,
            peer_state=peer_state if peer_coord_on else None,
            peer_coord_on=peer_coord_on,
            now=now_ts,
            authenticated=token_ok,
        )
        diag = _merge_fork_diagnostics(agy_diag, codex_diag, authenticated=token_ok)
        any_live_ready = bool(diag["antigravity_auto_ready"] or diag["codex_auto_ready"])
        mode_info = _daemon_mode_info(config, store, state, live_ready=any_live_ready)
        result = {
            "instance": "antigravity",
            "origin": FORK_URL,
            **mode_info,
            "quota_source": "cached_state" if cached_snapshot is not None else "none",
            "quota_observed_at": cached_observed_at,
            **diag,
        }
        if facts["status"] not in {"verified", "fork_process_unavailable"} or result["instance_quarantined"]:
            if facts["status"] in _TRANSIENT_STARTUP_STATUSES:
                result["cloudcli"] = {"connection": facts["status"]}
            if main_store is not None:
                result["scenarios"] = build_three_scenarios_summary(
                    config, main_store, store, fork_diag=diag, now=now_ts,
                )
            return result
        if not ANTIGRAVITY_TOKEN_FILE.exists() and not ANTIGRAVITY_TOKEN_FILE.is_symlink():
            result["cloudcli"] = {"connection": "antigravity_cloudcli_login_required"}
            result["auto_ready"] = False
            result["antigravity_auto_ready"] = False
            result["codex_auto_ready"] = False
            result.update(_daemon_mode_info(config, store, state, live_ready=False))
            if main_store is not None:
                result["scenarios"] = build_three_scenarios_summary(
                    config, main_store, store, fork_diag=result, now=now_ts,
                )
            return result
        client = fork_client(config, authenticated=True)
        result["cloudcli"] = client.check()
        adapter = AntigravityAdapter(
            client, interruption_policy=config.antigravity_interruption_policy,
        )
        if query_quota:
            adapter.snapshot = adapter.read_quota()
            live_codex_snap = None
            shared_prod_quota = None
            if fork_codex_supported:
                f_scope = fork_codex_binding.instance_scope() if fork_bstatus == "verified" else None
                live_codex_snap = build_codex_adapter(config, fork_codex_binding).read_quota(f_scope)
                result["codex_quota"] = asdict(live_codex_snap)
                if f_scope is None or live_codex_snap.scope != f_scope:
                    live_codex_snap = replace(
                        live_codex_snap, status="unknown", reason=live_codex_snap.reason or "codex_scope_unverified",
                    )
                elif fork_codex_binding.same_verified_account(official_binding):
                    shared_prod_quota = live_codex_snap
            now_ts = time.time()
            state = store.read()
            peer_state = peer_store.read() if peer_store is not None else {}
            live_agy_diag = _runtime_diagnostic(
                state,
                facts,
                config=config,
                snapshot=adapter.snapshot,
                meter_reasons=adapter._meter_reasons,
                now=now_ts,
                strict_freshness=True,
            )
            live_codex_diag = _fork_codex_diagnostic(
                state,
                facts,
                config=config,
                binding_status=fork_bstatus,
                codex_snapshot=live_codex_snap,
                peer_state=peer_state if peer_coord_on else None,
                peer_coord_on=peer_coord_on,
                now=now_ts,
                strict_freshness=True,
                authenticated=True,
            )
            live_diag = _merge_fork_diagnostics(live_agy_diag, live_codex_diag, authenticated=True)
            any_live_ready = bool(live_diag["antigravity_auto_ready"] or live_diag["codex_auto_ready"])
            result.update(
                _daemon_mode_info(config, store, state, live_ready=any_live_ready),
                **live_diag,
            )
            result["quota_source"] = "live_query"
            result["quota_observed_at"] = adapter.snapshot.observed_at
            result["quota"] = asdict(adapter.snapshot)
            if main_store is not None:
                result["scenarios"] = build_three_scenarios_summary(
                    config,
                    main_store,
                    store,
                    prod_quota=shared_prod_quota,
                    fork_diag=result,
                    now=now_ts,
                    strict_freshness=True,
                )
        elif main_store is not None:
            result["scenarios"] = build_three_scenarios_summary(
                config, main_store, store, fork_diag=result, now=time.time(), strict_freshness=False,
            )
        if session_id is not None:
            session_info = inspect_session(client, runtime, session_id)
            if session_info.get("mapping") == "matched":
                target, mark_err = _mark_target_error(client, runtime, facts, session_id)
                if mark_err is None and query_quota and target is not None:
                    scoped = adapter.read_quota(target.scope)
                    if scoped.status != "available":
                        mark_err = scoped.reason or "antigravity_meter_unverified"
                session_info["mark_ready"] = mark_err is None
                session_info["mark_reason"] = mark_err
                step = session_info.get("native_user_step")
                if mark_err is None and type(step) is int:
                    session_info["mark_command"] = (
                        f".venv/bin/python -B -m cloudcli_autoresume mark-antigravity-quota "
                        f"{session_info['app_id']} --native-step {step}"
                    )
            result["session"] = session_info
        return result
    except (CloudCLIError, ConfigError) as error:
        err_text = str(error)
        failed = {
            **result,
            **_daemon_mode_info(config, store, state, live_ready=False),
            "cloudcli": {"connection": err_text},
            "auto_ready": False,
            "antigravity_auto_ready": False,
            "codex_auto_ready": False,
        }
        providers = failed.get("providers")
        if isinstance(providers, dict):
            updated_providers = {}
            for p_name, p_entry in providers.items():
                if isinstance(p_entry, dict):
                    reasons = list(p_entry.get("blocking_reasons") or ())
                    if err_text not in reasons:
                        reasons.insert(0, err_text)
                    updated_providers[p_name] = {**p_entry, "auto_ready": False, "blocking_reasons": reasons}
                else:
                    updated_providers[p_name] = p_entry
            failed["providers"] = updated_providers
        if main_store is not None:
            failed["scenarios"] = build_three_scenarios_summary(
                config, main_store, store, fork_diag=failed, now=time.time(),
            )
        return failed
    finally:
        public.close()
        if client:
            client.close()
