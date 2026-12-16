"""Independent observer for the authorized fork, within the existing sidecar."""

from collections import Counter
from dataclasses import asdict, replace
import logging
from queue import Empty, Queue
import stat
import time
from threading import Event, Thread

from .auth import ANTIGRAVITY_TOKEN_FILE, save_token
from .cloudcli import CloudCLIClient, CloudCLIError
from .config import ConfigError, credential
from .notify import deliver_due, log_notice, queue_notice, send_wechat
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
from .scheduler import Scheduler, scope_key
from .state import StateError, StateStore

LOG = logging.getLogger(__name__)


def fork_store(store):
    return StateStore(store.directory / "antigravity")


def fork_client(config, *, authenticated=False):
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
                          antigravity_fork=True)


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
    marked_waiting = sum(task.get("status") in {"waiting_quota", "ready"} for task in tasks)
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
        for task in tasks
        if task.get("status") == "ready"
        and strict_ready
        and (
            task.get("session", {}).get("permission_mode") != "bypassPermissions"
            or strict_unrestricted_ready
        )
        and (task.get("session", {}).get("scope") or {}).get("meter") in verified_meters
        and (task.get("session", {}).get("scope") or {}).get("meter") not in limited_meters
    )
    auto_ready = bool(strict_ready and verified_meters)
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
        "auto_ready": auto_ready,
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


def observe_fork(config, store, once, mode, stop=None):
    if mode == "resume" and not config.resume_session_ids:
        raise ConfigError("resume_requires_explicit_session_ids")
    stop = stop or Event()
    runtime, public = ForkRuntime(), fork_client(config)
    client = None
    token_generation = None
    next_runtime = 0.0
    quota = _QuotaObserver(config)
    live_notice = mode in {"auto", "resume"} and config.wechat_enabled
    diagnostic = {}
    current_facts = {"status": "unchecked"}
    try:
        with store.daemon_lock():
            with store.edit() as state:
                state["discovery"].update(instance="antigravity", mode=mode)
            def review_eligible(session):
                return mode != "resume" or session.app_id in config.resume_session_ids

            def dispatch_eligible(session):
                return review_eligible(session) and (
                    session.permission_mode != "bypassPermissions"
                    or bool(diagnostic.get("strict_unrestricted_ready"))
                )

            scheduler = Scheduler(
                store, config, {}, lambda _: None,
                manual_review=review_eligible if mode in {"auto", "resume"} else None,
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
                        diagnostic = _runtime_diagnostic(state, current_facts, config=config, now=time.time())
                    next_runtime = now + min(config.idle_quota_interval, 60)
                    if change not in {"verified", "fork_process_unavailable"}:
                        quota.invalidate()
                        with store.edit() as state:
                            state["discovery"]["quota_refresh_pending"] = True
                        if client:
                            client.close()
                        client = None
                try:
                    # An exact known layout can still be observed from an isolated
                    # process namespace. The missing process evidence stays visible.
                    if (diagnostic["fork_runtime"] not in {"verified", "fork_process_unavailable"}
                            or diagnostic["instance_quarantined"]):
                        raise CloudCLIError("antigravity_instance_unverified")
                    if not ANTIGRAVITY_TOKEN_FILE.exists():
                        raise CloudCLIError("antigravity_cloudcli_login_required")
                    token_info = ANTIGRAVITY_TOKEN_FILE.stat()
                    generation = token_info.st_ino, token_info.st_mtime_ns
                    if client is None or token_generation != generation:
                        if client:
                            client.close()
                        client = fork_client(config, authenticated=True)
                        token_generation = generation
                        adapter = AntigravityAdapter(
                            client, interruption_policy=config.antigravity_interruption_policy,
                        )
                        scheduler.adapters["antigravity"] = adapter
                        scheduler.session_state = lambda app_id: resume_target(client, runtime, app_id)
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
                    live = strict_live and diagnostic["auto_ready"]
                    batch.discovery.update(
                        diagnostic,
                        instance="antigravity",
                        mode=mode,
                        effective_mode=mode if live or mode == "dry-run" else "observe",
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
                    if any(
                        item.confirmed and item.error_code == STRUCTURED_QUOTA_ERROR_CODE
                        for item in annotated.events
                    ):
                        quota.invalidate()
                    scheduler.record_observations(annotated)
                    if not stop.is_set():
                        scheduler.confirm_dispatches(
                            lambda *args: confirm_resume(client, runtime, *args), stop.is_set,
                        )
                        due = (
                            scheduler.next_quota_check("antigravity", eligible=dispatch_eligible)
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
                                    eligible=dispatch_eligible,
                                )
                        diagnostic = _runtime_diagnostic(
                            store.read(),
                            current_facts,
                            config=config,
                            snapshot=adapter.snapshot,
                            meter_reasons=adapter._meter_reasons,
                            now=time.time(),
                        )
                        live = strict_live and diagnostic["auto_ready"]
                        if (live and adapter.snapshot is not None and adapter.snapshot.status == "observed"
                                and not stop.is_set()):
                            scheduler.dispatch_next(
                                dispatch_eligible, lambda original, text: send_resume(
                                    client, runtime, public, current_facts, original, text, config.cloudcli_timeout,
                                ),
                            )
                            diagnostic = _runtime_diagnostic(
                                store.read(),
                                current_facts,
                                config=config,
                                snapshot=adapter.snapshot,
                                meter_reasons=adapter._meter_reasons,
                                now=time.time(),
                            )
                        with store.edit() as state:
                            state["discovery"].update(
                                diagnostic,
                                instance="antigravity",
                                mode=mode,
                                effective_mode=mode if live or mode == "dry-run" else "observe",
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
                stop.wait(min(config.poll_interval, 0.25) if pending_replay else config.poll_interval)
    finally:
        public.close()
        if client:
            client.close()


def _send_notice(content):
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


def check_fork(config, store, query_quota, session_id=None, *, startup_wait=None):
    runtime, public = ForkRuntime(), fork_client(config)
    client = None
    wait_budget = _startup_wait_budget(config) if startup_wait is None else max(0.0, float(startup_wait))
    state = store.read()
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
        diag = _runtime_diagnostic(state, facts, config=config, now=time.time())
        mode_info = _daemon_mode_info(config, store, state, live_ready=diag["auto_ready"])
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
            return result
        if not ANTIGRAVITY_TOKEN_FILE.exists():
            result["cloudcli"] = {"connection": "antigravity_cloudcli_login_required"}
            result["auto_ready"] = False
            result.update(_daemon_mode_info(config, store, state, live_ready=False))
            return result
        client = fork_client(config, authenticated=True)
        result["cloudcli"] = client.check()
        adapter = AntigravityAdapter(
            client, interruption_policy=config.antigravity_interruption_policy,
        )
        if query_quota:
            adapter.snapshot = adapter.read_quota()
            state = store.read()
            live_diag = _runtime_diagnostic(
                state,
                facts,
                config=config,
                snapshot=adapter.snapshot,
                meter_reasons=adapter._meter_reasons,
                now=time.time(),
                strict_freshness=True,
            )
            result.update(
                _daemon_mode_info(config, store, state, live_ready=live_diag["auto_ready"]),
                **live_diag,
            )
            result["quota_source"] = "live_query"
            result["quota_observed_at"] = adapter.snapshot.observed_at
            result["quota"] = asdict(adapter.snapshot)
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
        return {**result, "cloudcli": {"connection": str(error)}, "auto_ready": False}
    finally:
        public.close()
        if client:
            client.close()
