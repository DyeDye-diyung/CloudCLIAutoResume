"""Command-line entry point for observation and opt-in exact-session resume."""
import argparse
from collections import Counter
from dataclasses import asdict
from datetime import UTC, datetime
import json
import logging
from logging.handlers import RotatingFileHandler
import os
from pathlib import Path
import shutil
import signal
import stat
import sys
from threading import Event, Thread
import time
from zoneinfo import ZoneInfo

from .antigravity import (
    build_fork_codex_binding,
    build_three_scenarios_summary,
    capture_peer_codex_baseline,
    check_fork,
    fork_client,
    fork_store,
    fork_worker,
    mark_interruption,
    observe_fork,
    reconcile_peer_codex_session_with_baseline,
)
from .auth import ANTIGRAVITY_TOKEN_FILE, interactive_login, save_token, user_credential
from .autoresearch_wake import DEV_CONTROL, WakePoll, cancel_wake
from .cloudcli import CloudCLIClient, CloudCLIError, _RESUME_SERVER_VERSIONS
from .config import CONFIG_PATH, Config, ConfigError, credential, load
from .notify import (
    NoticeDeliveryUnknown,
    deliver_due,
    describe_binding_status,
    log_notice,
    queue_notice,
    send_wechat,
    task_stage_label,
)
from .providers.antigravity import FORK_URL, ForkRuntime, meter_diagnostics_from_snapshot
from .providers.base import provider_capability
from .providers.binding import CodexBinding
from .providers.codex import CodexAdapter
from .providers.recovery import CodexRecovery
from .providers.rollout import FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN
from .scheduler import Scheduler, cancel_task
from .state import StateError, StateStore

LOG = logging.getLogger("cloudcli_autoresume")


def _parser():
    parser = argparse.ArgumentParser(prog="cloudcli-autoresume")
    parser.add_argument("--config", type=Path, help="配置文件路径")
    commands = parser.add_subparsers(dest="command", required=True)
    login = commands.add_parser("login", help="交互登录本机 CloudCLI，将 JWT 保存在私有文件")
    run = commands.add_parser("run", help="观察会话和额度")
    run.add_argument("--mode", choices=("observe", "dry-run", "auto", "resume"))
    run.add_argument("--dev-wake", action="store_true", help="隔离验收使用相邻 AutoResearch-dev，关闭额度派发")
    run.add_argument("--once", action="store_true", help="只运行一次观察循环")
    run.add_argument("--service-log", action="store_true", help="在私有状态目录保留滚动服务日志")
    status = commands.add_parser("status", help="读取本地状态")
    status.add_argument("--json", action="store_true")
    cancel = commands.add_parser("cancel", help="取消本地候选")
    cancel.add_argument("task_id")
    check = commands.add_parser("check", help="检查只读连接和配置")
    check.add_argument(
        "--quota", action="store_true", help="执行一次所选实例的只读额度查询",
    )
    check.add_argument("--auto-ready", action="store_true", help="账号、原生接口或共享额度未确认时返回失败")
    check.add_argument("--session-id", help="核对一条 Antigravity 会话的双 ID 及原生工作区")
    mark = commands.add_parser("mark-antigravity-quota", help="标记确切的 Antigravity 原生失败轮次")
    mark.add_argument("app_id")
    mark.add_argument("--native-step", type=int, required=True, help="check 返回的 native_user_step")
    for command in (login, run, status, cancel, check):
        command.add_argument("--instance", choices=("production", "antigravity"), default="production")
    commands.add_parser("notify-test", help="通过既有微信 Hook 发送一条明确标记的测试消息")
    return parser


def _binding(config, *, instance_only=False):
    return CodexBinding(
        Path(config.codex_binding_file).expanduser(), Path(config.codex_auth_file).expanduser(),
        config.codex_executable, cloudcli_url=config.cloudcli_url, instance_only=instance_only,
    )


def _adapter(config, binding=None):
    return CodexAdapter(
        executable=config.codex_executable,
        auth_file=Path(config.codex_auth_file).expanduser(),
        timeout=config.quota_timeout,
        freshness=config.quota_freshness,
        binding=binding,
        watch_retry=config.waiting_quota_interval,
    )


def _client(config):
    token, token_file = user_credential()

    def persist_renewal(previous, refreshed):
        if token_file is not None:
            try:
                save_token(token_file, refreshed, previous=previous)
            except ConfigError:
                LOG.warning("CloudCLI JWT 已在内存续期，私有文件更新失败")

    return CloudCLIClient(
        config.cloudcli_url,
        token=token,
        agent_key=credential("CLOUDCLI_AGENT_KEY"),
        timeout=config.cloudcli_timeout,
        discovery_interval=config.discovery_interval,
        on_renewal=persist_renewal,
    )


def _display_time(timestamp, zone):
    if timestamp is None:
        return "未知"
    value = datetime.fromtimestamp(timestamp, UTC)
    local = value.astimezone(zone)
    name = "北京时间" if zone.key == "Asia/Shanghai" else local.tzname()
    return f"{local:%Y-%m-%d %H:%M:%S} {name}"


def _print_scenarios_text(scenarios: dict) -> None:
    labels = (
        ("production_codex", "场景1 官方 CloudCLI（3001）· Codex"),
        ("fork_codex", "场景2 新 fork（3102）· Codex"),
        ("fork_antigravity", "场景3 新 fork（3102）· Antigravity"),
    )
    print("三场景自动续跑就绪状态：")
    for key, title in labels:
        info = scenarios.get(key) or {}
        ready_text = "就绪" if info.get("auto_ready") else "未就绪"
        unrestricted_text = "支持" if info.get("unrestricted_resume_ready") else "未就绪"
        tasks = info.get("tasks") or {}
        if info.get("provider") == "codex":
            detail = (
                f"绑定 {info.get('instance_binding_category') or info.get('instance_binding') or '未知'}  "
                f"额度 {info.get('quota_status') or 'unavailable'}"
            )
        else:
            meters = ",".join(info.get("verified_meters") or ()) or "无"
            detail = (
                f"策略 {info.get('effective_interruption_policy') or '未知'}  "
                f"已核验组 {meters}"
            )
        blocking = info.get("blocking_reasons") or ()
        block_suffix = f"  阻塞 {','.join(str(b) for b in blocking)}" if blocking and not info.get("auto_ready") else ""
        task_blocking = tasks.get("task_blocking_reasons") or ()
        task_block_suffix = f"  任务暂缓 {','.join(str(b) for b in task_blocking)}" if task_blocking else ""
        dispatchable = tasks.get("dispatchable", tasks.get("ready", 0))
        print(
            f"  {title}：自动续跑 {ready_text}  无限制模式 {unrestricted_text}  {detail}  "
            f"等待 {tasks.get('waiting', 0)}  可派发 {dispatchable}  "
            f"成功 {tasks.get('resumed', 0)}  失败 {tasks.get('resume_failed', 0)}{block_suffix}{task_block_suffix}"
        )


def _status(store, config, machine):
    state = store.read()
    state.pop("wake_runs", None)
    state["wake_entries"] = config.wake_entries
    scenarios = build_three_scenarios_summary(config, store, fork_store(store))
    providers = {
        "codex", "claude", "opencode", "cursor", "antigravity", "gemini",
        *(task["session"]["provider"] for task in state["tasks"].values()),
    }
    discovered = state["discovery"].get("providers", [])
    providers.update(provider for provider in discovered if isinstance(provider, str))
    codex = _adapter(config)
    capabilities = [
        asdict(codex.capabilities() if provider == "codex" else provider_capability(provider))
        for provider in sorted(providers)
    ]
    discovery = state["discovery"]
    counts = discovery.get("sessions_by_provider", {})
    summary = {}
    for provider in sorted(providers):
        tasks = [task for task in state["tasks"].values() if task["session"]["provider"] == provider]
        snapshots = [row for row in state["snapshots"].values() if row["provider"] == provider]
        latest = max(snapshots, key=lambda row: row["observed_at"], default=None)
        ineligible = Counter(task.get("reason") or "unverified" for task in tasks
                             if task["status"] in {"observed", "needs_attention"})
        resume_failed = sum(
            t["status"] == "needs_attention"
            and (t.get("failure_stage") == "resume_failed" or t.get("dispatch") is not None)
            for t in tasks
        )
        needs_attention = sum(t["status"] == "needs_attention" for t in tasks)
        binding_code = discovery.get("codex_instance_binding", "unchecked") if provider == "codex" else "unverified"
        summary[provider] = {
            "sessions": counts.get(provider, 0),
            "running": discovery.get("running_by_provider", {}).get(provider, 0),
            "binding": binding_code,
            "binding_category": describe_binding_status(binding_code) if provider == "codex" else "unverified",
            "quota": latest["status"] if latest else "unavailable",
            "quota_reason": latest["reason"] if latest else None,
            "ready": sum(t["status"] == "ready" for t in tasks),
            "dispatchable": (
                scenarios["production_codex"]["tasks"]["dispatchable"]
                if provider == "codex"
                else 0
            ),
            "waiting": sum(t["status"] == "waiting_quota" for t in tasks),
            "dispatching": sum(t["status"] in {"dispatching", "accepted"} for t in tasks),
            "resumed": sum(t["status"] == "resumed" for t in tasks),
            "resume_failed": resume_failed,
            "needs_attention": needs_attention - resume_failed,
            "observed": sum(t["status"] == "observed" for t in tasks),
            "ineligible": sum(ineligible.values()),
            "reasons": dict(ineligible),
        }
    if machine:
        print(json.dumps({
            **state,
            "capabilities": capabilities,
            "provider_summary": summary,
            "scenarios": scenarios,
        }, ensure_ascii=False, indent=2))
        return
    zone = ZoneInfo(config.timezone)
    print(f"CloudCLI 观察状态 {discovery.get('connection', '尚无观测')}  "
          f"模式 {discovery.get('mode', '未启动')}")
    print(f"项目 {discovery.get('projects', 0)}  会话 {discovery.get('sessions', 0)}  "
          f"运行 {discovery.get('running', 0)}")
    _print_scenarios_text(scenarios)
    if config.wake_entries or state.get("wakes"):
        poll = state.get("wake_poll", {})
        print("科研唤醒", ",".join(config.wake_entries) or "关闭", poll.get("roots", {}))
        for label, jobs in (("科研", state.get("wakes", {})), ("预览", poll.get("preview", {}))):
            for rid, job in jobs.items():
                print(label, rid, job.get("entry") or "-", job["status"], job["reason"])
    for item in capabilities:
        row = summary[item["provider"]]
        binding_display = row["binding_category"] if item["provider"] == "codex" else row["binding"]
        print(f"{item['provider']}  会话 {row['sessions']}  运行 {row['running']}  绑定 {binding_display}  "
              f"额度 {row['quota']}  已入队等待 {row['waiting']}  额度恢复可派发 {row['dispatchable']}  "
              f"自动续跑成功 {row['resumed']}  恢复失败 {row['resume_failed']}  "
              f"需人工处理 {row['needs_attention']}  仅观察 {row['observed']}")
    for snapshot in state["snapshots"].values():
        age = time.time() - snapshot["observed_at"]
        if snapshot.get("recheck_after_dispatch"):
            freshness = "派发后待复查"
        else:
            freshness = "新鲜" if -1 <= age < config.quota_freshness else "陈旧"
        print(f"{snapshot['provider']}  额度 {snapshot['status']}  {freshness}  "
              f"{'已绑定范围' if snapshot['scope'] else '会话身份待验证'}  {snapshot['reason'] or ''}")
        for window in snapshot["windows"]:
            usage = window["used_percent"]
            used = f"已用 {usage:g}%" if usage is not None else (
                f"剩余 {window['remaining']:g}" if window["remaining"] is not None else "用量未知"
            )
            print(f"  {window['bucket_id']} / {window['kind']}  {used}  "
                  f"刷新 {_display_time(window['resets_at'], zone)}")
    for task in state["tasks"].values():
        session = task["session"]
        perm = session.get("permission_mode") or "未知"
        print(f"{task['task_id']}  {task['status']}（{task_stage_label(task)}）  权限 {perm}  "
              f"{_label(session['project_name'])} / {_label(session['title'])}  "
              f"刷新 {_display_time(task['resets_at'], zone)}  "
              f"复查 {_display_time(task['next_check_at'], zone)}  {task.get('reason') or ''}")
    print(f"任务共 {len(state['tasks'])} 个")


def _label(value):
    return "".join(char for char in value if char.isprintable())[:120]


def _observe(config, store, once, mode, *, service_log=False, dev_wake=False):
    allowed = frozenset(config.resume_session_ids)
    if mode == "resume" and not allowed:
        raise ConfigError("resume_requires_explicit_session_ids")
    stop = Event()
    old_handlers = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
    client = _client(config)
    binding = _binding(config, instance_only=mode in {"dry-run", "auto"})
    fork_binding = build_fork_codex_binding(config, official_binding=binding)
    peer_fork_store = fork_store(store) if config.antigravity_enabled else None
    peer_fork_client = None
    peer_fork_token_gen = None

    def _reset_peer_fork_client():
        nonlocal peer_fork_client, peer_fork_token_gen
        if peer_fork_client is not None:
            peer_fork_client.close()
            peer_fork_client = None
        peer_fork_token_gen = None

    def get_peer_fork_client():
        nonlocal peer_fork_client, peer_fork_token_gen
        if not config.antigravity_enabled:
            _reset_peer_fork_client()
            return None
        try:
            info = ANTIGRAVITY_TOKEN_FILE.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                _reset_peer_fork_client()
                return None
            gen = (info.st_ino, info.st_mtime_ns, info.st_mode, info.st_uid, info.st_size)
            if peer_fork_client is None or peer_fork_token_gen != gen:
                _reset_peer_fork_client()
                candidate = fork_client(config, authenticated=True)
                if not candidate._user_token:
                    candidate.close()
                    return None
                peer_fork_client = candidate
                peer_fork_token_gen = gen
            return peer_fork_client
        except (ConfigError, OSError):
            _reset_peer_fork_client()
            return None

    def peer_verified_fork_origins():
        if binding.same_verified_account(fork_binding):
            return (FORK_CODEX_ORIGIN,)
        return ()

    recovery = CodexRecovery(
        client,
        Path(config.codex_auth_file).expanduser(),
        binding,
        allowed_origins=(OFFICIAL_CODEX_ORIGIN,),
        peer_origins_provider=peer_verified_fork_origins,
    )
    codex = _adapter(config, binding)
    def eligible(session):
        return session.provider == "codex" and (mode == "auto" or session.app_id in allowed)

    scheduler = Scheduler(
        store,
        config,
        {"codex": codex},
        recovery.session,
        manual_review=eligible if mode in {"resume", "auto"} else None,
        peer_store=peer_fork_store,
        peer_reconcile=(
            (
                lambda original, baseline, *, peer_has_history=False: reconcile_peer_codex_session_with_baseline(
                    get_peer_fork_client,
                    original,
                    baseline,
                    peer_has_history=peer_has_history,
                    created_on_peer=recovery.created_on_peer(original),
                    origin_verified_self=recovery.created_on_self(original),
                )
            )
            if peer_fork_store is not None
            else None
        ),
        peer_baseline_capture=(
            (lambda cand: capture_peer_codex_baseline(get_peer_fork_client, cand))
            if peer_fork_store is not None
            else None
        ),
    )
    live_notice = mode in {"resume", "auto"} and config.wechat_enabled

    def send_notice(content):
        return send_wechat("CloudCLIAutoResume", content)

    previous_error = None
    next_binding_check = 0.0
    binding_status = "unchecked"
    log_handler = None
    fork_thread = wake_thread = None
    next_wake = 0.0
    try:
        with store.daemon_lock():
            if service_log:
                log_handler = RotatingFileHandler(store.directory / "service.log", maxBytes=1024 * 1024,
                                                  backupCount=3, encoding="utf-8")
                log_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
                logging.getLogger().addHandler(log_handler)
            LOG.info("观察程序启动 [%s]", mode)
            with store.edit() as state:
                state["discovery"]["mode"] = mode
            if mode == "auto":
                scheduler.start_auto()
            scheduler.cap_waiting_checks()
            scheduler.recover_simulated_claims()
            quota_changed = False
            while not stop.is_set():
                if time.monotonic() >= next_binding_check:
                    binding_status, refreshed_at = binding.check_instance(
                        refresh_timeout=config.quota_timeout if mode == "auto" else None,
                    )
                    with store.edit() as state:
                        discovery = state["discovery"]
                        previous = discovery.get("codex_instance_binding")
                        refreshed = (mode == "auto" and refreshed_at is not None
                                     and refreshed_at != state.get("codex_binding_refreshed_at"))
                        if binding_status == "verified":
                            state.pop("codex_binding_alert", None)
                            state["notification_outbox"].get("codex_binding", {}).pop("pending", None)
                        elif mode == "auto" and live_notice and state.get("codex_binding_alert") != binding_status:
                            state["codex_binding_alert"] = binding_status
                            queue_notice(state, "codex_binding", "binding", time.time(), config.notification_delay)
                        if refreshed:
                            state["codex_binding_refreshed_at"] = refreshed_at
                            if live_notice:
                                queue_notice(state, "codex_binding_refreshed", "binding_refreshed", refreshed_at, 0)
                        discovery["codex_instance_binding"] = binding_status
                    if refreshed:
                        codex.watch_quota(False)
                        LOG.info("Codex 实例绑定已自动复核并保存")
                    elif mode == "auto" and binding_status != "verified" and previous != binding_status:
                        LOG.info("Codex 实例绑定待复核 [%s]", binding_status)
                    next_binding_check = time.monotonic() + min(config.idle_quota_interval, 60)
                if fork_thread is None and config.antigravity_enabled and not once and (mode != "resume" or dev_wake):
                    # Isolated wake dispatch still needs continuous 3102 foreground evidence.
                    fork_thread = Thread(target=fork_worker, name="antigravity-observer", daemon=True,
                                         args=(config, fork_store(store), False, "observe" if dev_wake else mode, stop))
                    fork_thread.start()
                observed = False
                try:
                    batch = client.poll(store.read()["cursors"])
                except CloudCLIError as error:
                    reason = str(error)
                    if previous_error != reason:
                        LOG.info("CloudCLI 观察暂不可用 [%s]", reason)
                    previous_error = reason
                    with store.edit() as state:
                        state["discovery"]["connection"] = reason
                        if live_notice and error.status in {401, 403} and not state["discovery"].get("auth_alert"):
                            state["discovery"]["auth_alert"] = True
                            queue_notice(state, "cloudcli_auth", "authentication", time.time(), 0)
                else:
                    previous_error = None
                    batch.discovery["codex_instance_binding"] = binding_status
                    batch.discovery["mode"] = mode
                    scheduler.record_observations(recovery.enrich(batch))
                    observed = True
                if stop.is_set():
                    break
                scheduler.confirm_dispatches(recovery.confirm, stop.is_set)
                if not once:
                    codex.watch_quota(scheduler.next_quota_check("codex") is not None)
                    quota_changed = quota_changed or codex.wait_for_quota_change(0, stop)
                scheduler.tick(stop.is_set, quota_changed="codex" if quota_changed else None)
                dispatched = None
                live_resume = mode == "resume" or (mode == "auto" and binding_status == "verified")
                if live_resume and not dev_wake and observed and not stop.is_set():
                    dispatched = scheduler.dispatch_next(
                        eligible,
                        lambda session, content: client.send_resume(
                            session, content, verify_turn=recovery.verify_turn,
                        ),
                    )
                if mode != "resume" and not dispatched and not stop.is_set():
                    quota = scheduler.refresh_unbound("codex")
                    if live_notice and quota and quota.status in {"auth_required", "available"}:
                        with store.edit() as state:
                            if quota.status == "auth_required":
                                if not state.get("codex_quota_auth_alert"):
                                    queue_notice(state, "codex_quota_auth", "quota_authentication", time.time(), 0)
                                    state["codex_quota_auth_alert"] = True
                            else:
                                state.pop("codex_quota_auth_alert", None)
                if stop.is_set():
                    break
                deliver_due(store, send_notice if live_notice else log_notice, time.time(),
                            config.notification_attempts, config.notification_retry,
                            config.timezone, live=live_notice)
                if (config.wake_entries and time.monotonic() >= next_wake
                        and (wake_thread is None or not wake_thread.is_alive())):
                    poll = WakePoll(config, store, mode, stop, dev_wake=dev_wake)
                    if once:
                        poll.run()
                    else:
                        wake_thread = Thread(target=poll.run, name="colab-wake-poll", daemon=True)
                        wake_thread.start()
                    next_wake = time.monotonic() + 45
                if once:
                    break
                next_check = scheduler.next_quota_check("codex")
                codex.watch_quota(next_check is not None)
                delay = config.poll_interval
                if next_check is not None:
                    delay = min(delay, max(0, next_check - time.time()))
                quota_changed = codex.wait_for_quota_change(delay, stop)
            if config.antigravity_enabled and once and mode != "resume" and not stop.is_set():
                fork_worker(config, fork_store(store), True, mode, stop)
    except (CloudCLIError, ConfigError, OSError, StateError) as error:
        if service_log:
            LOG.error("侧车运行暂停 [%s]", type(error).__name__)
        raise
    finally:
        stop.set()
        if wake_thread is not None:
            wake_thread.join(timeout=1)
        if fork_thread is not None:
            fork_thread.join(timeout=1)
        codex.watch_quota(False)
        client.close()
        if peer_fork_client is not None:
            peer_fork_client.close()
        LOG.info("观察程序退出 [%s]", mode)
        if log_handler:
            logging.getLogger().removeHandler(log_handler)
            log_handler.close()
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


def _check(config, store, query_quota, auto_ready=False, *, startup_wait=None):
    # A temporary lock probes write access without altering the persisted queue.
    wait_budget = (
        min(max(float(config.cloudcli_timeout), 1.0), 8.0)
        if startup_wait is None
        else max(0.0, float(startup_wait))
    )
    deadline = time.monotonic() + wait_budget
    client = _client(config)
    compatible = False
    cloud = {}
    try:
        while True:
            try:
                cloud = client.check()
                if auto_ready:
                    health = client._get("/health")
                    compatible = isinstance(health, dict) and health.get("version") in _RESUME_SERVER_VERSIONS
                break
            except CloudCLIError as error:
                cloud = {"connection": str(error)}
                remaining = deadline - time.monotonic()
                if error.status not in (None, 502, 503, 504) or remaining <= 0:
                    break
                time.sleep(min(0.25, max(0.01, remaining)))
    finally:
        client.close()
    binding = _binding(config, instance_only=True)
    bstatus = binding.instance_status()
    state = store.read()
    daemon_active = store.is_daemon_running()
    last_mode = state.get("discovery", {}).get("mode")
    daemon_mode = (last_mode or config.mode) if daemon_active else None
    has_cached_quota = any(
        isinstance(row, dict) and row.get("provider") == "codex"
        for row in state.get("snapshots", {}).values()
    )
    if not daemon_active or daemon_mode is None:
        effective_mode = "observe"
    elif daemon_mode in {"dry-run", "resume"}:
        effective_mode = daemon_mode
    elif daemon_mode == "auto":
        effective_mode = "auto" if bstatus == "verified" else "observe"
    else:
        effective_mode = "observe"
    result = {
        "mode": config.mode,
        "check_mode": "read_only",
        "configured_mode": config.mode,
        "daemon_active": daemon_active,
        "daemon_mode": daemon_mode,
        "effective_mode": effective_mode,
        "quota_source": "live_query" if (query_quota or auto_ready) else ("cached_state" if has_cached_quota else "none"),
        "state": "readable",
        "codex_instance_binding": bstatus,
        "codex_instance_binding_category": describe_binding_status(bstatus),
        "cloudcli": cloud,
        "codex_cli_available": shutil.which(config.codex_executable) is not None,
    }
    valid = True
    live_snap = None
    if query_quota or auto_ready:
        scope = binding.instance_scope() if result["codex_instance_binding"] == "verified" else None
        live_snap = _adapter(config, binding).read_quota(scope)
        result["codex"] = asdict(live_snap)
        if auto_ready:
            valid = (cloud.get("authenticated") is True and compatible and scope is not None
                     and live_snap.status == "available" and live_snap.scope == scope and not live_snap.reason
                     and {(window.window_id, window.duration_minutes) for window in live_snap.windows}
                         == {("primary", 300), ("secondary", 10080)}
                     and all(window.resets_at is not None and window.used_percent is not None
                             for window in live_snap.windows))
            result["auto_ready"] = valid
    result["scenarios"] = build_three_scenarios_summary(
        config,
        store,
        fork_store(store),
        prod_binding_status=bstatus,
        prod_quota=live_snap if (live_snap is not None and (not auto_ready or valid)) else (
            {"status": "unknown", "reason": "codex_scope_unverified"} if (auto_ready and not valid and live_snap is not None) else None
        ),
        prod_authenticated=cloud.get("authenticated") is True,
        prod_connection=cloud.get("connection"),
        now=time.time(),
        strict_freshness=bool(query_quota or auto_ready),
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if valid else 2


def main(argv=None):
    args = _parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    try:
        config = load(args.config or CONFIG_PATH, required=args.config is not None)
        if args.command == "notify-test":
            when = _display_time(time.time(), ZoneInfo("Asia/Shanghai"))
            message = (f"CloudCLIAutoResume 真实投递测试\n{when}\n"
                       "Provider：Codex，模型：验收样本\n"
                       "额度类型：合成样本，受影响任务：0，等待：0，成功：0，失败：0\n"
                       "状态：仅验证通知通道，无实际额度中断或恢复。")
            delivered = send_wechat("CloudCLIAutoResume 测试", message)
            print("微信测试已由服务接收。" if delivered else "现有 Hook 已关闭微信通知。")
            return 0 if delivered else 1
        if args.command == "login":
            fork = args.instance == "antigravity"
            client = fork_client(config) if fork else CloudCLIClient(config.cloudcli_url, timeout=config.cloudcli_timeout)
            try:
                if fork:
                    wait_budget = min(max(float(config.cloudcli_timeout), 1.0), 8.0)
                    facts = ForkRuntime().inspect(client, startup_wait=wait_budget)
                    if facts["status"] not in {"verified", "fork_process_unavailable"}:
                        raise ConfigError(facts["status"])
                    interactive_login(client, FORK_URL, token_file=ANTIGRAVITY_TOKEN_FILE)
                else:
                    interactive_login(client, config.cloudcli_url)
            finally:
                client.close()
            print("CloudCLI 登录成功，JWT 已保存到私有文件。")
            return 0
        store = StateStore(Path(config.state_dir).expanduser())
        if args.command == "mark-antigravity-quota":
            task_id = mark_interruption(config, fork_store(store), args.app_id, args.native_step)
            print(f"Antigravity 额度等待任务 {task_id}")
            return 0
        fork = args.instance == "antigravity"
        if fork:
            store = fork_store(store)
        if args.command == "check":
            if fork:
                result = check_fork(config, store, args.quota or args.auto_ready, args.session_id)
                print(json.dumps(result, ensure_ascii=False, indent=2))
                if ((args.auto_ready and not result.get("auto_ready"))
                        or result.get("cloudcli", {}).get("authenticated") is not True
                        or args.session_id and result.get("session", {}).get("mapping") != "matched"):
                    return 2
                return 0
            if args.session_id:
                raise ConfigError("session_id_requires_antigravity_instance")
            return _check(config, store, args.quota, args.auto_ready)
        if args.command == "status":
            if fork:
                state = store.read()
                # Internal installation metadata is only used for generation comparison.
                state.pop("fork_runtime", None)
                state.pop("wake_runs", None)
                state.pop("fork_last_change", None)
                discovery = state["discovery"]
                discovery.pop("account_scope", None)
                quota = state["snapshots"].get("antigravity:unbound")
                tasks = list(state["tasks"].values())
                marked_waiting = sum(t["status"] in {"waiting_quota", "ready"} for t in tasks)
                status_freshness = (
                    config.quota_freshness
                    if marked_waiting > 0
                    else max(config.quota_freshness, config.idle_quota_interval + max(config.poll_interval * 4, 60))
                )
                meter_diag = meter_diagnostics_from_snapshot(
                    quota, freshness=status_freshness, now=time.time(),
                )
                main_st = StateStore(Path(config.state_dir).expanduser())
                scenarios = build_three_scenarios_summary(config, main_st, store)

                def _provider_counts(provider_name: str) -> dict:
                    rows = [
                        t for t in tasks
                        if (t.get("session") or {}).get("provider", "antigravity") == provider_name
                    ]
                    rf = sum(
                        t["status"] == "needs_attention"
                        and (t.get("failure_stage") == "resume_failed" or t.get("dispatch") is not None)
                        for t in rows
                    )
                    na = sum(t["status"] == "needs_attention" for t in rows) - rf
                    return {
                        "sessions": discovery.get("sessions_by_provider", {}).get(provider_name, 0),
                        "running": discovery.get("running_by_provider", {}).get(provider_name, 0),
                        "waiting": sum(t["status"] == "waiting_quota" for t in rows),
                        "ready": sum(t["status"] == "ready" for t in rows),
                        "dispatching": sum(t["status"] in {"dispatching", "accepted"} for t in rows),
                        "resumed": sum(t["status"] == "resumed" for t in rows),
                        "resume_failed": rf,
                        "needs_attention": na,
                        "observed": sum(t["status"] == "observed" for t in rows),
                    }

                resume_failed = sum(
                    t["status"] == "needs_attention"
                    and (t.get("failure_stage") == "resume_failed" or t.get("dispatch") is not None)
                    for t in tasks
                )
                needs_attention = sum(t["status"] == "needs_attention" for t in tasks) - resume_failed
                task_summary = {
                    "waiting": sum(t["status"] == "waiting_quota" for t in tasks),
                    "ready": sum(t["status"] == "ready" for t in tasks),
                    "dispatching": sum(t["status"] in {"dispatching", "accepted"} for t in tasks),
                    "resumed": sum(t["status"] == "resumed" for t in tasks),
                    "resume_failed": resume_failed,
                    "needs_attention": needs_attention,
                    "observed": sum(t["status"] == "observed" for t in tasks),
                }
                fork_provider_summary = {
                    "antigravity": {
                        **_provider_counts("antigravity"),
                        "dispatchable": scenarios["fork_antigravity"]["tasks"]["dispatchable"],
                        "auto_ready": scenarios["fork_antigravity"]["auto_ready"],
                    },
                    "codex": {
                        **_provider_counts("codex"),
                        "dispatchable": scenarios["fork_codex"]["tasks"]["dispatchable"],
                        "auto_ready": scenarios["fork_codex"]["auto_ready"],
                        "binding": scenarios["fork_codex"]["instance_binding"],
                        "binding_category": scenarios["fork_codex"]["instance_binding_category"],
                        "quota": scenarios["fork_codex"]["quota_status"],
                    },
                }
                state.update(
                    instance="antigravity",
                    origin=FORK_URL,
                    enabled_in_sidecar=config.antigravity_enabled,
                    meter_diagnostics=meter_diag,
                    task_summary=task_summary,
                    provider_summary=fork_provider_summary,
                    scenarios=scenarios,
                )
                if args.json:
                    print(json.dumps(state, ensure_ascii=False, indent=2))
                else:
                    zone = ZoneInfo(config.timezone)
                    quota_row = quota or {}
                    policy = discovery.get("interruption_policy", config.antigravity_interruption_policy)
                    effective_policy = discovery.get("effective_interruption_policy", "operator_attested")
                    policy_label = (
                        policy
                        if effective_policy == policy
                        else f"{policy}（实际生效 {effective_policy}）"
                    )
                    strict_label = "就绪" if discovery.get("strict_resume_ready") else "未就绪"
                    unrestricted_label = "就绪" if discovery.get("strict_unrestricted_ready") else "未就绪"
                    structured_label = "就绪" if discovery.get("structured_quota_ready") else "未就绪"
                    print(f"Fork {FORK_URL}  {discovery.get('connection', '尚无观测')}  "
                          f"模式 {discovery.get('effective_mode', 'observe')}  Antigravity策略 {policy_label}")
                    print(f"fork {discovery.get('fork_version') or '未知'}  agy {discovery.get('agy_version') or '未知'}  "
                          f"运行实例 {discovery.get('fork_runtime', 'unchecked')}  "
                          f"AGY严格续聊 {strict_label}  AGY无限制续聊 {unrestricted_label}  AGY自动中断识别 {structured_label}")
                    _print_scenarios_text(scenarios)
                    for pname in ("antigravity", "codex"):
                        prow = fork_provider_summary[pname]
                        ready_tag = "就绪" if prow["auto_ready"] else "未就绪"
                        print(f"  [{pname}] 自动续跑 {ready_tag}  会话 {prow['sessions']}  运行 {prow['running']}  "
                              f"等待 {prow['waiting']}  可派发 {prow['dispatchable']}  成功 {prow['resumed']}  "
                              f"失败 {prow['resume_failed']}  需人工 {prow['needs_attention']}  仅观察 {prow['observed']}")
                    verified_str = ",".join(meter_diag["verified_meters"]) or "无"
                    limited_str = ",".join(meter_diag["limited_meters"]) or "无"
                    print(f"Antigravity 范围 按模型组  整包额度 {quota_row.get('status', 'unknown')}  "
                          f"已核验组 {verified_str}  受限组 {limited_str}")
                    for meter, info in meter_diag["meter_status"].items():
                        print(f"  模型组 {meter}  状态 {info['status']}  "
                              f"刷新 {_display_time(info.get('resets_at'), zone)}  {info.get('reason') or ''}")
                    for task in tasks:
                        perm = task["session"].get("permission_mode") or "未知"
                        prov = task["session"].get("provider") or "antigravity"
                        print(f"{task['task_id']}  [{prov}]  {task['status']}（{task_stage_label(task)}）  权限 {perm}  "
                              f"{task['session']['app_id']}  {task.get('reason') or ''}")
            else:
                _status(store, config, args.json)
        elif args.command == "cancel":
            if args.task_id.startswith("wake-"):
                cancelled = cancel_wake(StateStore(Path(config.state_dir).expanduser()), args.task_id)
            else:
                cancelled = cancel_task(store, args.task_id, time.time())
            if not cancelled:
                print("找不到可取消的本地任务。", file=sys.stderr)
                return 1
            print("已取消本地等待任务。")
        else:
            managed_mode = os.environ.get("CLOUDCLI_AUTORESUME_PM2_MODE") if args.service_log else None
            mode = args.mode or managed_mode or config.mode
            if mode not in {"observe", "dry-run", "auto", "resume"}:
                raise ConfigError("config_invalid_mode")
            if args.dev_wake:
                defaults = Config()
                if (mode not in ("observe", "dry-run", "resume") or fork or args.service_log
                        or not args.config or config.wechat_enabled or not config.wake_entries
                        or not config.antigravity_enabled or not config.resume_session_ids
                        or store.directory.resolve() == Path(defaults.state_dir).expanduser().resolve()
                        or set(config.wake_roots).intersection(defaults.wake_roots)):
                    raise ConfigError("dev_wake_requires_isolated_config_and_test_sessions")
                if (not DEV_CONTROL.is_file() or DEV_CONTROL.resolve() != DEV_CONTROL
                        or not os.access(DEV_CONTROL, os.X_OK)):
                    raise ConfigError(f"dev_wake_cli_unavailable: {DEV_CONTROL}")
                LOG.info("隔离科研接续 CLI [%s]", DEV_CONTROL)
            if fork:
                stop = Event()
                handlers = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
                try:
                    observe_fork(config, store, args.once, mode, stop)
                finally:
                    for sig, handler in handlers.items():
                        signal.signal(sig, handler)
            else:
                _observe(config, store, args.once, mode, service_log=args.service_log, dev_wake=args.dev_wake)
    except (CloudCLIError, ConfigError, NoticeDeliveryUnknown, StateError) as error:
        LOG.error("操作暂停 [%s]", error)
        return 2
    except (KeyError, OSError, TypeError, ValueError, OverflowError):
        LOG.error("操作暂停 [invalid_state_or_unsupported_contract]")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
