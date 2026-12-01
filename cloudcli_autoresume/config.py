"""Non-secret configuration and runtime credentials supplied by the operator."""
from dataclasses import dataclass, field, fields
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo
import json
import math
import os


CONFIG_PATH = Path("~/.config/cloudcli-autoresume/config.json").expanduser()


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    mode: str = "observe"
    state_dir: str = "~/.local/state/cloudcli-autoresume"
    cloudcli_url: str = "http://127.0.0.1:3001"
    cloudcli_timeout: float = 5
    poll_interval: float = 5
    discovery_interval: float = 45
    codex_executable: str = "codex"
    codex_auth_file: str = "~/.codex/auth.json"
    codex_model_buckets: dict[str, list[str]] = field(default_factory=dict)
    quota_timeout: float = 12
    quota_freshness: float = 120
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
    if not isinstance(values, dict) or set(values) - {field.name for field in fields(Config)}:
        raise ConfigError("config_unknown_field")
    config = Config(**values)
    for field in fields(Config):
        value = getattr(config, field.name)
        default = field.default
        if isinstance(default, str) and (not isinstance(value, str) or not value.strip()):
            raise ConfigError(f"config_invalid_{field.name}")
        if isinstance(default, (int, float)):
            integral = field.name in {"max_checks", "terminal_limit", "notification_attempts"}
            minimum = 0 if field.name in {"reset_buffer", "notification_delay"} else 1
            if (type(value) not in (int, float) or not math.isfinite(value) or value < minimum
                    or (integral and type(value) is not int)):
                raise ConfigError(f"config_invalid_{field.name}")
    if config.mode not in {"observe", "dry-run"}:
        raise ConfigError("mode_observe_or_dry_run_only")
    if (not isinstance(config.codex_model_buckets, dict) or any(
            not isinstance(model, str) or not model.strip() or not isinstance(buckets, list) or not buckets
            or any(not isinstance(bucket, str) or not bucket.strip() for bucket in buckets)
            for model, buckets in config.codex_model_buckets.items()
    )):
        raise ConfigError("config_invalid_codex_model_buckets")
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


def credential(name: str, *, default_file: Path | None = None) -> str | None:
    """Read the explicit environment variable or a user-owned private token file."""
    value = os.environ.get(name)
    filename = os.environ.get(name + "_FILE") or (default_file if not value else None)
    if value and filename:
        raise ConfigError("credential_source_ambiguous")
    if filename:
        try:
            path = Path(filename).expanduser()
            info = path.stat()
            if info.st_uid != os.getuid() or info.st_mode & 0o077 or not path.is_file():
                raise ConfigError("credential_file_permissions")
            with path.open(encoding="utf-8") as stream:
                value = stream.read(8193).strip()
        except (OSError, UnicodeError):
            raise ConfigError("credential_file_unreadable") from None
    if value and (len(value) > 8192 or not value.isascii() or any(c.isspace() for c in value)):
        raise ConfigError("credential_invalid")
    return value or None
