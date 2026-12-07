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
import sys
from threading import Event, Thread
import time
from zoneinfo import ZoneInfo

from .antigravity import check_fork, fork_client, fork_store, fork_worker, mark_interruption, observe_fork
from .auth import ANTIGRAVITY_TOKEN_FILE, interactive_login, save_token, user_credential
from .cloudcli import CloudCLIClient, CloudCLIError, _RESUME_SERVER_VERSION
from .config import CONFIG_PATH, ConfigError, credential, load
from .notify import NoticeDeliveryUnknown, deliver_due, log_notice, queue_notice, send_wechat
from .providers.antigravity import FORK_URL, ForkRuntime
from .providers.base import provider_capability
from .providers.binding import CodexBinding
from .providers.codex import CodexAdapter
from .providers.recovery import CodexRecovery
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


def _status(store, config, machine):
    state = store.read()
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
        summary[provider] = {
            "sessions": counts.get(provider, 0),
            "running": discovery.get("running_by_provider", {}).get(provider, 0),
            "binding": discovery.get("codex_instance_binding", "unchecked") if provider == "codex" else "unverified",
            "quota": latest["status"] if latest else "unavailable",
            "quota_reason": latest["reason"] if latest else None,
            "ready": sum(t["status"] == "ready" for t in tasks),
            "waiting": sum(t["status"] == "waiting_quota" for t in tasks),
            "ineligible": sum(ineligible.values()),
            "reasons": dict(ineligible),
        }
    if machine:
        print(json.dumps({**state, "capabilities": capabilities, "provider_summary": summary},
                         ensure_ascii=False, indent=2))
        return
    zone = ZoneInfo(config.timezone)
    print(f"CloudCLI 观察状态 {discovery.get('connection', '尚无观测')}  "
          f"模式 {discovery.get('mode', '未启动')}")
    print(f"项目 {discovery.get('projects', 0)}  会话 {discovery.get('sessions', 0)}  "
          f"运行 {discovery.get('running', 0)}")
    for item in capabilities:
        row = summary[item["provider"]]
        print(f"{item['provider']}  会话 {row['sessions']}  运行 {row['running']}  绑定 {row['binding']}  "
              f"额度 {row['quota']}  候选 {row['ready']}  等待 {row['waiting']}  证据不足 {row['ineligible']}")
    for snapshot in state["snapshots"].values():
        age = time.time() - snapshot["observed_at"]
        if snapshot.get("recheck_after_dispatch"):
            freshness = "派发后待复查"
        else:
            freshness = "新鲜" if 0 <= age < config.quota_freshness else "陈旧"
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
        print(f"{task['task_id']}  {task['status']}  "
              f"{_label(session['project_name'])} / {_label(session['title'])}  "
              f"刷新 {_display_time(task['resets_at'], zone)}  "
              f"复查 {_display_time(task['next_check_at'], zone)}  {task.get('reason') or ''}")
    print(f"任务共 {len(state['tasks'])} 个")


def _label(value):
    return "".join(char for char in value if char.isprintable())[:120]


def _observe(config, store, once, mode, *, service_log=False):
    allowed = frozenset(config.resume_session_ids)
    if mode == "resume" and not allowed:
        raise ConfigError("resume_requires_explicit_session_ids")
    stop = Event()
    old_handlers = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
    client = _client(config)
    binding = _binding(config, instance_only=mode in {"dry-run", "auto"})
    recovery = CodexRecovery(client, Path(config.codex_auth_file).expanduser(), binding)
    codex = _adapter(config, binding)
    def eligible(session):
        return session.provider == "codex" and (mode == "auto" or session.app_id in allowed)

    scheduler = Scheduler(
        store, config, {"codex": codex}, recovery.session,
        manual_review=eligible if mode in {"resume", "auto"} else None,
    )
    live_notice = mode in {"resume", "auto"} and config.wechat_enabled

    def send_notice(content):
        return send_wechat("CloudCLIAutoResume", content)

    previous_error = None
    next_binding_check = 0.0
    binding_status = "unchecked"
    log_handler = None
    fork_thread = None
    try:
        with store.daemon_lock():
            if service_log:
                log_handler = RotatingFileHandler(store.directory / "service.log", maxBytes=1024 * 1024,
                                                  backupCount=3, encoding="utf-8")
                log_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
                logging.getLogger().addHandler(log_handler)
            LOG.info("观察程序启动 [%s]", mode)
            if config.antigravity_enabled and not once and mode != "resume":
                fork_thread = Thread(target=fork_worker, name="antigravity-observer", daemon=True,
                                     args=(config, fork_store(store), False, mode, stop))
                fork_thread.start()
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
                if live_resume and observed and not stop.is_set():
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
        if fork_thread is not None:
            fork_thread.join(timeout=1)
        codex.watch_quota(False)
        client.close()
        LOG.info("观察程序退出 [%s]", mode)
        if log_handler:
            logging.getLogger().removeHandler(log_handler)
            log_handler.close()
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


def _check(config, store, query_quota, auto_ready=False):
    # A temporary lock probes write access without altering the persisted queue.
    store.read()
    client = _client(config)
    compatible = False
    try:
        try:
            cloud = client.check()
            if auto_ready:
                health = client._get("/health")
                compatible = isinstance(health, dict) and health.get("version") == _RESUME_SERVER_VERSION
        except CloudCLIError as error:
            cloud = {"connection": str(error)}
    finally:
        client.close()
    binding = _binding(config, instance_only=True)
    result = {"mode": config.mode, "state": "readable", "codex_instance_binding": binding.instance_status(),
              "cloudcli": cloud, "codex_cli_available": shutil.which(config.codex_executable) is not None}
    valid = True
    if query_quota or auto_ready:
        scope = binding.instance_scope() if result["codex_instance_binding"] == "verified" else None
        snapshot = _adapter(config, binding).read_quota(scope)
        result["codex"] = asdict(snapshot)
        if auto_ready:
            valid = (cloud.get("authenticated") is True and compatible and scope is not None
                     and snapshot.status == "available" and snapshot.scope == scope and not snapshot.reason
                     and {(window.window_id, window.duration_minutes) for window in snapshot.windows}
                         == {("primary", 300), ("secondary", 10080)}
                     and all(window.resets_at is not None and window.used_percent is not None
                             for window in snapshot.windows))
            result["auto_ready"] = valid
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
                    facts = ForkRuntime().inspect(client)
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
                state.pop("fork_last_change", None)
                discovery = state["discovery"]
                discovery.pop("account_scope", None)
                state.update(instance="antigravity", origin=FORK_URL, enabled_in_sidecar=config.antigravity_enabled)
                if args.json:
                    print(json.dumps(state, ensure_ascii=False, indent=2))
                else:
                    quota = state["snapshots"].get("antigravity:unbound", {})
                    print(f"Antigravity {FORK_URL}  {discovery.get('connection', '尚无观测')}  "
                          f"模式 {discovery.get('effective_mode', 'observe')}")
                    print(f"fork {discovery.get('fork_version') or '未知'}  agy {discovery.get('agy_version') or '未知'}  "
                          f"运行实例 {discovery.get('fork_runtime', 'unchecked')}")
                    print(f"项目 {discovery.get('projects', 0)}  会话 "
                          f"{discovery.get('sessions_by_provider', {}).get('antigravity', 0)}  "
                          f"运行 {discovery.get('running_by_provider', {}).get('antigravity', 0)}  "
                          f"候选 {len(state['tasks'])}")
                    print(f"范围 按模型组  额度 {quota.get('status', 'unknown')}")
                    for task in state["tasks"].values():
                        print(f"{task['task_id']}  {task['status']}  {task['session']['app_id']}  {task.get('reason') or ''}")
            else:
                _status(store, config, args.json)
        elif args.command == "cancel":
            if not cancel_task(store, args.task_id, time.time()):
                print("找不到可取消的本地任务。", file=sys.stderr)
                return 1
            print("已取消本地等待任务。")
        else:
            managed_mode = os.environ.get("CLOUDCLI_AUTORESUME_PM2_MODE") if args.service_log else None
            mode = args.mode or managed_mode or config.mode
            if mode not in {"observe", "dry-run", "auto", "resume"}:
                raise ConfigError("config_invalid_mode")
            if fork:
                stop = Event()
                handlers = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
                try:
                    observe_fork(config, store, args.once, mode, stop)
                finally:
                    for sig, handler in handlers.items():
                        signal.signal(sig, handler)
            else:
                _observe(config, store, args.once, mode, service_log=args.service_log)
    except (CloudCLIError, ConfigError, NoticeDeliveryUnknown, StateError) as error:
        LOG.error("操作暂停 [%s]", error)
        return 2
    except (KeyError, OSError, TypeError, ValueError, OverflowError):
        LOG.error("操作暂停 [invalid_state_or_unsupported_contract]")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
