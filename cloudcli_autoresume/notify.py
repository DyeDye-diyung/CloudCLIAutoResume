"""Durable notification batching and the existing WeChat hook."""

from datetime import UTC, datetime
import json
import logging
from pathlib import Path
import re
from runpy import run_path
from zoneinfo import ZoneInfo


_NOTICE_TITLES = {
    "interrupted": "额度中断",
    "queued": "已进入等待队列",
    "affected_added": "新增受影响任务",
    "reset_changed": "预计刷新时间变更",
    "quota_recovered": "额度恢复",
    "resumed": "已确认恢复",
    "resume_failed": "恢复失败",
    "needs_attention": "需要人工处理",
    "authentication": "CloudCLI 登录失效",
    "binding": "Codex 计量绑定失效",
    "binding_refreshed": "Codex 实例绑定已自动恢复",
    "fork_codex_binding": "Fork Codex 计量绑定失效",
    "fork_codex_binding_refreshed": "Fork Codex 实例绑定已自动就绪",
    "quota_authentication": "Codex 额度认证失效",
    "antigravity_authentication": "Antigravity 网页登录失效",
    "antigravity_review": "Antigravity 实例复核",
}
_STATUS_TITLES = {
    "observed": "已观察",
    "waiting_quota": "等待额度",
    "ready": "可复核",
    "dispatching": "发送中",
    "accepted": "已接纳",
    "resumed": "已恢复",
    "needs_attention": "需要人工处理",
    "cancelled": "已取消",
    "superseded": "已由后续轮次接管",
}
_BINDING_CATEGORIES = {
    "verified": "已核验",
    "runtime_environment_override": "环境覆盖",
    "runtime_config_override": "配置覆盖",
    "cloudcli_environment_layer_unverified": "环境配置层变化",
    "binding_launcher_generation_changed": "启动入口代际变化",
    "cloudcli_instance_version_unverified": "服务版本变化",
    "cloudcli_codex_selection_unverified": "解析器变化",
    "cloudcli_runtime_files_changed": "运行时文件变化",
    "binding_executable_changed": "可执行文件变化",
    "binding_identity_changed": "真实身份变化",
    "binding_auth_source_changed": "认证来源变化",
    "binding_config_changed": "本地配置变化",
    "binding_service_changed": "服务进程变化",
    "instance_binding_or_service_missing": "绑定或服务缺失",
    "fork_codex_binding_pending_refresh": "待自动核验保存",
    "fork_codex_requires_upgraded_fork": "fork 版本不支持 app-server",
    "fork_codex_runtime_files_changed": "fork Codex 运行时文件变化",
    "fork_codex_runtime_files_missing": "fork Codex 运行时文件缺失",
    "fork_codex_selection_unverified": "fork Codex 解析器未核验",
    "fork_codex_originator_contract_unverified": "fork Codex 来源标识未核验",
    "fork_codex_service_missing": "fork 服务缺失",
}


def describe_binding_status(status: object) -> str:
    code = _field(status)
    category = _BINDING_CATEGORIES.get(code)
    return f"{category}（{code}）" if category and category != code else code


def task_stage_label(task: dict) -> str:
    status = task.get("status")
    if status == "waiting_quota":
        return "已进入等待队列"
    if status == "ready":
        return "额度恢复待派发"
    if status in {"dispatching", "accepted"}:
        return "派发确认中"
    if status == "resumed":
        return "自动续跑成功"
    if status == "needs_attention":
        if task.get("failure_stage") == "resume_failed" or task.get("dispatch") is not None:
            return "恢复失败（需人工处理）"
        return "需要人工处理（未入队）"
    if status == "observed":
        return "仅观察"
    return _STATUS_TITLES.get(status, "未知")


class NoticeDeliveryUnknown(Exception):
    """The sink could not determine whether it delivered the message."""


def log_notice(message: str):
    """Simulate delivery locally."""
    logging.getLogger(__name__).info("%s", message)


def send_wechat(title: str, content: str, *, hook_path: Path | None = None) -> bool:
    """Explicit delivery through the existing Hook, outside the observer."""
    path = hook_path or Path("~/.codex/hooks/wxpush_notify.py").expanduser()
    try:
        hook = run_path(str(path))
        config = json.loads(hook["CONFIG"].read_text(encoding="utf-8"))
        if not config.get("enabled", True):
            return False
        hook["send_wxpush"](title, content)
    except Exception:
        # Never propagate the Hook's network payload or diagnostic text.
        raise NoticeDeliveryUnknown("wechat_delivery_unconfirmed") from None
    return True


def queue_notice(state, group_id, kind, now, delay):
    if kind not in _NOTICE_TITLES:
        raise ValueError("unsupported notification kind")
    group = state["notification_outbox"].setdefault(group_id, {})
    pending = group.setdefault("pending", {"kinds": [], "due_at": now + delay})
    if kind not in pending["kinds"]:
        pending["kinds"].append(kind)


def _field(value):
    return " ".join(str(value).split())[:96] if value else "未知"


def _values(values):
    return "、".join(sorted({_field(value) for value in values})[:12]) or "未知"


def _format_time(value, zone):
    if value is None:
        return "未知"
    timestamp = datetime.fromtimestamp(value, UTC)
    local = timestamp.astimezone(zone)
    name = "北京时间" if getattr(zone, "key", None) == "Asia/Shanghai" else local.tzname()
    return f"{local:%Y-%m-%d %H:%M:%S} {name}（{timestamp:%Y-%m-%d %H:%M:%S} UTC）"


def _summary(state, group_id, kinds, zone, now, *, live):
    heading = "CloudCLIAutoResume 通知" if live else "CloudCLI 模拟通知"
    if kinds == ["authentication"]:
        return (f"{heading}｜CloudCLI 登录失效\n"
                f"检测时间：{_format_time(now, zone)}\n"
                "恢复已暂停。请在 VPS 运行 cloudcli_autoresume login 后重启观察。")
    if kinds == ["binding"]:
        reason = describe_binding_status(state["discovery"].get("codex_instance_binding"))
        return (f"{heading}｜Codex 计量绑定失效\n"
                f"检测时间：{_format_time(now, zone)}\n"
                f"状态：{reason}。Codex 保留观察。请在宿主重新核对实例绑定。")
    if kinds == ["binding_refreshed"]:
        return (f"{heading}｜Codex 实例绑定已自动恢复\n"
                f"完成时间：{_format_time(state.get('codex_binding_refreshed_at'), zone)}\n"
                "已核验原 ChatGPT 账号及计量范围，并保存实例绑定。Codex 自动续跑已启用。")
    if kinds == ["fork_codex_binding"]:
        reason = describe_binding_status(state["discovery"].get("fork_codex_instance_binding"))
        return (f"{heading}｜Fork Codex 计量绑定失效\n"
                f"检测时间：{_format_time(now, zone)}\n"
                f"状态：{reason}。新 fork（3102）中的 Codex 保留观察。请在宿主核对 fork Codex 绑定。")
    if kinds == ["fork_codex_binding_refreshed"]:
        return (f"{heading}｜Fork Codex 实例绑定已自动就绪\n"
                f"完成时间：{_format_time(state.get('fork_codex_binding_refreshed_at'), zone)}\n"
                "已核验新 fork（3102）的 Codex 运行时、原 ChatGPT 账号及计量范围。Fork Codex 自动续跑已启用。")
    if kinds == ["quota_authentication"]:
        return (f"{heading}｜Codex 额度认证失效\n"
                f"检测时间：{_format_time(now, zone)}\n"
                "ChatGPT 额度查询未获授权。恢复已暂停，请在 VPS 检查 Codex 的 ChatGPT 登录，再运行 check --auto-ready。")
    if kinds == ["antigravity_authentication"]:
        return (f"{heading}｜Antigravity 网页登录失效\n"
                f"检测时间：{_format_time(now, zone)}\n"
                "请在 VPS 运行 cloudcli_autoresume login --instance antigravity。")
    if kinds == ["antigravity_review"]:
        change = _field(state.get("fork_last_change", {}).get("kind"))
        return (f"{heading}｜Antigravity 实例复核\n"
                f"检测时间：{_format_time(now, zone)}\n"
                f"变化：{change}。可用 check --instance antigravity --auto-ready 核对发送条件。")
    tasks = [task for task in state["tasks"].values() if task.get("group_id") == group_id]
    sessions = [task["session"] for task in tasks]
    interruptions = [task["interruption"] for task in tasks]
    statuses = [task["status"] for task in tasks]
    queued_waiting = statuses.count("waiting_quota")
    recovering = sum(status in {"ready", "dispatching", "accepted"} for status in statuses)
    waiting = queued_waiting + recovering
    resumed = statuses.count("resumed")
    resume_failed = sum(
        task["status"] == "needs_attention"
        and (task.get("failure_stage") == "resume_failed" or task.get("dispatch") is not None)
        for task in tasks
    )
    failed = statuses.count("needs_attention")
    pre_queue_attention = failed - resume_failed
    if resumed and not waiting and not failed:
        stage_summary = "额度恢复｜自动续跑成功"
    elif resume_failed and not waiting and not resumed and not pre_queue_attention:
        stage_summary = "恢复失败｜需要人工处理"
    elif pre_queue_attention and not waiting and not resumed and not resume_failed:
        stage_summary = "额度中断｜未入队，需要人工处理"
    elif recovering and not queued_waiting and not failed and not resumed:
        stage_summary = "额度恢复｜准备自动续跑"
    elif queued_waiting and not recovering and not failed and not resumed:
        stage_summary = "额度中断｜已进入等待队列"
    else:
        parts = []
        if queued_waiting:
            parts.append(f"已进入等待队列 {queued_waiting} 个")
        if recovering:
            parts.append(f"额度恢复待续跑 {recovering} 个")
        if resumed:
            parts.append(f"自动续跑成功 {resumed} 个")
        if resume_failed:
            parts.append(f"恢复失败 {resume_failed} 个")
        if pre_queue_attention:
            parts.append(f"需要人工处理 {pre_queue_attention} 个")
        stage_summary = "、".join(parts) or "状态已更新"
    interrupted = [task["interrupted_at"] for task in tasks if task.get("interrupted_at") is not None]
    estimates = {task.get("resets_at") for task in tasks}
    known_estimates = sorted(value for value in estimates if value is not None)
    reset = "、".join(_format_time(value, zone) for value in known_estimates[:3])
    if len(known_estimates) > 3:
        reset += f" 等 {len(known_estimates)} 个时间"
    if None in estimates and reset:
        reset += "，部分任务未知"
    title = "、".join(_NOTICE_TITLES[kind] for kind in kinds)
    windows = [window for task in tasks for window in task.get("blocking_windows", [])]
    kinds_display = _values([item.get("kind") for item in interruptions] + [window["kind"] for window in windows])
    buckets = [bucket for item in interruptions for bucket in item.get("bucket_ids", [])]
    buckets += [window["bucket_id"] for window in windows]
    lines = [
        f"{heading}｜{title}",
        f"当前阶段：{stage_summary}",
        f"Provider：{_values(session.get('provider') for session in sessions)}",
        f"模型：{_values(session.get('model') for session in sessions)}",
        f"额度类型：{kinds_display}",
        f"额度桶：{ _values(buckets)}",
        f"首次中断：{_format_time(min(interrupted, default=None), zone)}",
        f"末次中断：{_format_time(max(interrupted, default=None), zone)}",
        f"预计刷新：{reset or '未知'}",
        f"等待 {waiting} 个，已恢复 {resumed} 个，需人工处理 {failed} 个，共 {len(tasks)} 个",
    ]
    for task in tasks[:12]:
        session = task["session"]
        project = _field(session.get("project_name") or session.get("project_id"))
        conversation = _field(session.get("title") or session.get("app_id"))
        status = _STATUS_TITLES.get(task["status"], "未知")
        line = f"- {project} / {conversation}｜{status}"
        if task.get("resumed_at") is not None:
            line += f"｜恢复于 {_format_time(task['resumed_at'], zone)}"
        reason = task.get("reason")
        if reason:
            safe_reason = reason if isinstance(reason, str) and re.fullmatch(r"[a-z0-9_-]{1,64}", reason) else "未分类"
            line += f"｜原因 {safe_reason}"
        perm = session.get("permission_mode")
        if isinstance(perm, str) and re.fullmatch(r"[A-Za-z0-9_-]{1,32}", perm):
            line += f"｜权限 {perm}"
        line += f"｜{task_stage_label(task)}"
        lines.append(line)
    if len(tasks) > 12:
        lines.append(f"另有 {len(tasks) - 12} 个任务")
    if "needs_attention" in kinds or "resume_failed" in kinds:
        lines.append("请在 CloudCLI 检查最新一轮及当前运行状态，再决定是否人工继续。")
    return "\n".join(lines)


def _finish(group, status, now):
    delivery = group.pop("delivery")
    group["last"] = {
        "kinds": delivery["kinds"],
        "attempts": delivery["attempts"],
        "status": status,
        "at": now,
    }


def _claim(state, group_id, now, zone, *, live):
    group = state["notification_outbox"].get(group_id, {})
    delivery = group.get("delivery")
    if delivery and delivery["status"] == "sending":
        _finish(group, "uncertain", now)
        return None
    if delivery is None:
        pending = group.get("pending")
        if pending is None or pending["due_at"] > now:
            return None
        delivery = group.pop("pending")
        delivery["attempts"] = 0
        delivery["message"] = _summary(state, group_id, delivery["kinds"], zone, now, live=live)
        group["delivery"] = delivery
    if delivery["due_at"] > now:
        return None
    delivery["attempts"] += 1
    delivery["status"] = "sending"
    return delivery["message"]


def deliver_due(store, sink, now, max_attempts, retry_seconds, timezone, *, live=False):
    """Deliver batched messages. Call only while holding the daemon lock."""
    if max_attempts < 1 or retry_seconds <= 0:
        raise ValueError("notification retry count and delay must be positive")
    zone = ZoneInfo(timezone) if isinstance(timezone, str) else timezone
    delivered = 0
    for group_id in store.read()["notification_outbox"]:
        with store.edit() as state:
            message = _claim(state, group_id, now, zone, live=live)
        if message is None:
            continue
        try:
            result = sink(message)
        except NoticeDeliveryUnknown:
            status = "uncertain"
        except Exception:
            status = "failed"
        else:
            status = "disabled" if result is False else "sent"
            delivered += status == "sent"
        with store.edit() as state:
            group = state["notification_outbox"][group_id]
            delivery = group["delivery"]
            if status == "failed" and delivery["attempts"] < max_attempts:
                delivery.update(status="retry", due_at=now + retry_seconds)
            else:
                _finish(group, status, now)
    return delivered
