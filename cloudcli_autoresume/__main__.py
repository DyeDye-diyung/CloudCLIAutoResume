"""Command-line entry point for observation and opt-in exact-session resume."""
import argparse
from dataclasses import asdict
from datetime import UTC, datetime
import json
import logging
from pathlib import Path
import shutil
import signal
import sys
from threading import Event
import time
from zoneinfo import ZoneInfo

from .auth import interactive_login, save_token, user_credential
from .cloudcli import CloudCLIClient, CloudCLIError
from .config import CONFIG_PATH, ConfigError, credential, load
from .notify import NoticeDeliveryUnknown, deliver_due, log_notice, queue_notice, send_wechat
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
    commands.add_parser("login", help="交互登录本机 CloudCLI，将 JWT 保存在私有文件")
    run = commands.add_parser("run", help="观察会话和额度")
    run.add_argument("--mode", choices=("observe", "dry-run", "resume"))
    run.add_argument("--once", action="store_true", help="只运行一次观察循环")
    commands.add_parser("status", help="读取本地状态").add_argument("--json", action="store_true")
    commands.add_parser("cancel", help="取消本地候选").add_argument("task_id")
    commands.add_parser("check", help="检查只读连接和配置").add_argument(
        "--quota", action="store_true", help="执行一次真实的 Codex 只读查询",
    )
    commands.add_parser("notify-test", help="通过既有微信 Hook 发送一条明确标记的测试消息")
    return parser


def _binding(config):
    return CodexBinding(
        Path(config.codex_binding_file).expanduser(), Path(config.codex_auth_file).expanduser(),
        config.codex_executable, cloudcli_url=config.cloudcli_url,
    )


def _adapter(config, binding=None):
    return CodexAdapter(
        executable=config.codex_executable,
        auth_file=Path(config.codex_auth_file).expanduser(),
        timeout=config.quota_timeout,
        freshness=config.quota_freshness,
        model_buckets=config.codex_model_buckets,
        binding=binding,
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
    if machine:
        print(json.dumps({**state, "capabilities": capabilities}, ensure_ascii=False, indent=2))
        return
    zone = ZoneInfo(config.timezone)
    print(f"CloudCLI 观察状态 {state['discovery'].get('connection', '尚无观测')}")
    for item in capabilities:
        print(f"{item['provider']}  {item['status']}")
    for snapshot in state["snapshots"].values():
        age = time.time() - snapshot["observed_at"]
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


def _observe(config, store, once, mode):
    allowed = frozenset(config.resume_session_ids)
    if mode == "resume" and not allowed:
        raise ConfigError("resume_requires_explicit_session_ids")
    stop = Event()
    old_handlers = {sig: signal.signal(sig, lambda *_: stop.set()) for sig in (signal.SIGINT, signal.SIGTERM)}
    client = _client(config)
    binding = _binding(config)
    recovery = CodexRecovery(client, Path(config.codex_auth_file).expanduser(), binding)
    scheduler = Scheduler(
        store, config, {"codex": _adapter(config, binding)}, recovery.session,
        manual_review=(lambda session: session.app_id in allowed) if mode == "resume" else None,
    )
    live_notice = mode == "resume" and config.wechat_enabled

    def send_notice(content):
        return send_wechat("CloudCLIAutoResume", content)

    previous_error = None
    try:
        with store.daemon_lock():
            scheduler.recover_simulated_claims()
            while not stop.is_set():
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
                    scheduler.record_observations(recovery.enrich(batch))
                    observed = True
                scheduler.confirm_dispatches(recovery.confirm)
                scheduler.tick()
                if mode == "resume" and observed and not stop.is_set():
                    scheduler.dispatch_next(
                        lambda session: session.app_id in allowed,
                        lambda session, content: client.send_resume(
                            session, content, verify_turn=recovery.verify_turn,
                        ).status,
                    )
                elif mode != "resume":
                    scheduler.refresh_unbound("codex")
                deliver_due(store, send_notice if live_notice else log_notice, time.time(),
                            config.notification_attempts, config.notification_retry,
                            config.timezone, live=live_notice)
                if once:
                    break
                stop.wait(config.poll_interval)
    finally:
        client.close()
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)


def _check(config, store, query_quota):
    # A temporary lock probes write access without altering the persisted queue.
    store.read()
    client = _client(config)
    try:
        try:
            cloud = client.check()
        except CloudCLIError as error:
            cloud = {"connection": str(error)}
    finally:
        client.close()
    result = {"mode": config.mode, "state": "readable",
              "cloudcli": cloud, "codex_cli_available": shutil.which(config.codex_executable) is not None}
    if query_quota:
        result["codex"] = asdict(_adapter(config, _binding(config)).read_quota(None))
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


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
            client = CloudCLIClient(config.cloudcli_url, timeout=config.cloudcli_timeout)
            try:
                interactive_login(client, config.cloudcli_url)
            finally:
                client.close()
            print("CloudCLI 登录成功，JWT 已保存到私有文件。")
            return 0
        store = StateStore(Path(config.state_dir).expanduser())
        if args.command == "check":
            return _check(config, store, args.quota)
        if args.command == "status":
            _status(store, config, args.json)
        elif args.command == "cancel":
            if not cancel_task(store, args.task_id, time.time()):
                print("找不到可取消的本地任务。", file=sys.stderr)
                return 1
            print("已取消本地等待任务。")
        else:
            LOG.info("观察程序启动 [%s]", args.mode or config.mode)
            _observe(config, store, args.once, args.mode or config.mode)
    except (CloudCLIError, ConfigError, NoticeDeliveryUnknown, StateError) as error:
        LOG.error("操作暂停 [%s]", error)
        return 2
    except (KeyError, TypeError, ValueError, OverflowError):
        LOG.error("操作暂停 [invalid_state_or_unsupported_contract]")
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
