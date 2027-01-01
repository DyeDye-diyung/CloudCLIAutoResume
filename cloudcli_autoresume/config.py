"""Non-secret configuration and runtime credentials supplied by the operator."""
from dataclasses import dataclass, field, fields
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo
import json
import math
import os
import re
import stat


CONFIG_PATH = Path("~/.config/cloudcli-autoresume/config.json").expanduser()
DEFAULT_RESUME_PROMPT = (
    "此前本会话正在执行的任务因 AI 服务商额度限制而中断，现在相关额度已恢复可用。"
    "请根据本会话原始任务要求、历史上下文和当前实际执行进度，从尚未完成的步骤继续执行。"
    "先核对已有文件、运行中的外部作业及实际状态，避免重复执行已经完成的工作。"
    "继续遵循原有项目规则、全局规则、权限及资源限制，不引入无关任务。"
    "如果原任务实际上已经完成，则直接说明并结束；如果仍需要用户提供信息或进行授权，按照原有机制处理。"
)


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    mode: str = "observe"
    state_dir: str = "~/.local/state/cloudcli-autoresume"
    cloudcli_url: str = "http://127.0.0.1:3001"
    cloudcli_timeout: float = 5
    antigravity_enabled: bool = False
    antigravity_interruption_policy: str = "operator_attested"
    poll_interval: float = 5
    discovery_interval: float = 45
    codex_executable: str = "codex"
    codex_auth_file: str = "~/.codex/auth.json"
    codex_binding_file: str = "~/.config/cloudcli-autoresume/codex-binding.json"
    resume_session_ids: list[str] = field(default_factory=list)
    wake_diagnosis_enabled: bool = False
    wake_entries: list[str] = field(default_factory=list)
    wake_roots: list[str] = field(default_factory=lambda: [
        "/home/research/workspace/projects/AutoResearch/.autoresearch",
    ])
    resume_prompt: str = DEFAULT_RESUME_PROMPT
    launch_interval: float = 30
    confirmation_timeout: float = 120
    wechat_enabled: bool = True
    quota_timeout: float = 12
    quota_freshness: float = 120
    waiting_quota_interval: float = 60
    idle_quota_interval: float = 900
    reset_buffer: float = 60
    retry_base: float = 60
    retry_max: float = 1800
    max_checks: int = 8
    max_wait_age: float = 1209600
    terminal_retention: float = 2592000
    terminal_limit: int = 2000
    notification_delay: float = 30
    notification_reset_threshold: float = 900
    notification_attempts: int = 3
    notification_retry: float = 60
    timezone: str = "Asia/Shanghai"


def load(path: Path, *, required: bool = False) -> Config:
    try:
        with path.open(encoding="utf-8") as stream:
            values = json.load(stream)
    except FileNotFoundError:
        if required:
            raise ConfigError("config_missing") from None
        values = {}
    except (OSError, ValueError):
        raise ConfigError("config_unreadable") from None
    if not isinstance(values, dict):
        raise ConfigError("config_unknown_field")
    # The previous release used a per-model quota mapping. Existing private
    # configurations can still load, and binding now supplies the shared scope.
    values.pop("codex_model_buckets", None)
    if set(values) - {field.name for field in fields(Config)}:
        raise ConfigError("config_unknown_field")
    config = Config(**values)
    for field in fields(Config):
        value = getattr(config, field.name)
        default = field.default
        if isinstance(default, bool) and type(value) is not bool:
            raise ConfigError(f"config_invalid_{field.name}")
        if isinstance(default, str) and (not isinstance(value, str) or not value.strip()):
            raise ConfigError(f"config_invalid_{field.name}")
        if type(default) in (int, float):
            integral = field.name in {"max_checks", "terminal_limit", "notification_attempts"}
            minimum = 0 if field.name in {"reset_buffer", "notification_delay"} else 1
            if (type(value) not in (int, float) or not math.isfinite(value) or value < minimum
                    or (integral and type(value) is not int)):
                raise ConfigError(f"config_invalid_{field.name}")
    if config.mode not in {"observe", "dry-run", "auto", "resume"}:
        raise ConfigError("config_invalid_mode")
    if config.antigravity_interruption_policy not in {"operator_attested", "structured_auto"}:
        raise ConfigError("config_invalid_antigravity_interruption_policy")
    if (not isinstance(config.resume_session_ids, list) or any(
            not isinstance(item, str) or not 1 <= len(item) <= 128
            or not all(c.isascii() and (c.isalnum() or c in "_-") for c in item)
            for item in config.resume_session_ids
    )):
        raise ConfigError("config_invalid_resume_session_ids")
    if not isinstance(config.wake_entries, list) or any(
        item not in ("production_codex", "fork_codex", "fork_antigravity")
        for item in config.wake_entries
    ):
        raise ConfigError("config_invalid_wake_entries")
    if not isinstance(config.wake_roots, list) or not config.wake_roots or any(
        not isinstance(root, str) or not re.fullmatch(r"/[a-zA-Z0-9_./-]+", root)
        or str(Path(root).resolve()) != root for root in config.wake_roots
    ):
        raise ConfigError("config_invalid_wake_roots")
    if len(config.resume_prompt) > 8000:
        raise ConfigError("config_invalid_resume_prompt")
    if config.retry_max < config.retry_base:
        raise ConfigError("config_invalid_retry_interval")
    try:
        url = urlsplit(config.cloudcli_url)
        valid_url = (
            url.hostname and not url.username and not url.password and not url.query
            and not url.fragment and url.path in ("", "/")
            and (url.scheme == "https" or (url.scheme == "http" and url.hostname in {"127.0.0.1", "::1", "localhost"}))
        )
        port = url.port
        ZoneInfo(config.timezone)
    except (ValueError, KeyError, TypeError):
        raise ConfigError("config_invalid_endpoint_or_timezone") from None
    if not valid_url or port == 0:
        raise ConfigError("config_invalid_endpoint_or_timezone")
    return config


def credential(name: str, *, default_file: Path | None = None, use_environment=True) -> str | None:
    """Read the explicit environment variable or a user-owned private token file."""
    value = os.environ.get(name) if use_environment else None
    filename = (os.environ.get(name + "_FILE") if use_environment else None) or (default_file if not value else None)
    if value and filename:
        raise ConfigError("credential_source_ambiguous")
    if filename:
        try:
            path = Path(filename).expanduser()
            info = path.lstat()
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise ConfigError("credential_file_permissions")
            with path.open(encoding="utf-8") as stream:
                value = stream.read(8193).strip()
        except ConfigError:
            raise
        except (OSError, UnicodeError):
            raise ConfigError("credential_file_unreadable") from None
    if value and (len(value) > 8192 or not value.isascii() or any(c.isspace() for c in value)):
        raise ConfigError("credential_invalid")
    return value or None
