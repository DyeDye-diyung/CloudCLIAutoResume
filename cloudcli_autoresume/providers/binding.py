"""Fail-closed, host-local binding for a verified CloudCLI Codex meter."""

from __future__ import annotations

import argparse
import base64
from datetime import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import stat
import subprocess
from tempfile import NamedTemporaryFile
import tomllib
import time
from typing import Callable
from urllib.parse import urlsplit

from .base import AccountScope, Session
from .rollout import (
    CodexRollout,
    _BUCKET,
    _CREDIT_LIMITS,
    _KNOWN_REACHED_TYPES,
    _MAX_LINE,
    is_empty_auxiliary_rate_limit,
)

DEFAULT_BINDING_FILE = Path("~/.config/cloudcli-autoresume/codex-binding.json").expanduser()
DEFAULT_FORK_BINDING_FILE = Path("~/.config/cloudcli-autoresume/fork-codex-binding.json").expanduser()
_AUTH_CLAIM = "https://api.openai.com/auth"
_OPENAI_ISSUER = "https://auth.openai.com"
_CODEX_CLI = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,95}")
_THREAD_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
_UNSUPPORTED_ENV = {
    "OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN", "CODEX_AUTH_TOKEN",
    "OPENAI_BASE_URL", "CODEX_BASE_URL", "CHATGPT_BASE_URL",
    "OPENAI_ORGANIZATION", "OPENAI_ORG_ID", "OPENAI_PROJECT", "OPENAI_PROJECT_ID",
    "OPENAI_API_BASE", "AZURE_OPENAI_ENDPOINT", "AZURE_OPENAI_API_KEY", "CODEX_CONFIG",
    "CODEX_PROFILE", "CODEX_MODEL", "CODEX_MODEL_PROVIDER",
    "NODE_OPTIONS", "NODE_PATH",
}
_UNSUPPORTED_CONFIG = {
    "model_provider", "model_providers", "openai_base_url", "chatgpt_base_url",
    "forced_chatgpt_workspace_id", "forced_login_method", "profile", "profiles",
    "model_catalog_json", "experimental_context_compaction_model_provider",
}
_RECHECKABLE_CONFIG = {
    "agents", "approval_policy", "cli_auth_credentials_store", "hooks", "mcp_servers",
    "model", "model_reasoning_effort", "notice", "projects", "sandbox_mode",
    "sandbox_workspace_write", "tui",
}
_METADATA_LIMIT = 128 * 1024
_ROLLOUT_READ_LIMIT = 4 * 1024 * 1024
_ROLLOUT_MAX_SCAN = 256 * 1024 * 1024


class _Unverified(ValueError):
    """A fixed diagnostic suitable for host acceptance output."""


class _WaitingForRun(_Unverified):
    pass


class _WaitingForMeter(_Unverified):
    pass


def _private_json(path: Path) -> dict:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if info.st_uid != os.getuid() or info.st_mode & 0o077 or not stat.S_ISREG(info.st_mode):
            raise _Unverified("private_metadata_permissions")
        data = stream.read(_METADATA_LIMIT + 1)
    if len(data) > _METADATA_LIMIT:
        raise _Unverified("private_metadata_size")
    result = json.loads(data)
    if not isinstance(result, dict):
        raise _Unverified("private_metadata_format")
    return result


def _token_claims(token: str) -> dict:
    if not isinstance(token, str):
        raise _Unverified("auth_claims_missing")
    header, data, signature = token.split(".")
    if not header or not signature:
        raise _Unverified("auth_claims_missing")
    result = json.loads(base64.urlsafe_b64decode(data + "=" * (-len(data) % 4)))
    if not isinstance(result, dict):
        raise _Unverified("auth_claims_missing")
    return result


def _identity(auth_file: Path) -> tuple[str, str, str]:
    # Claims correlate two local sources. The quota RPC subsequently confirms
    # the workspace against the server, using these same file credentials.
    auth = _private_json(auth_file)
    if auth.get("auth_mode") not in (None, "chatgpt") or auth.get("OPENAI_API_KEY"):
        raise _Unverified("chatgpt_file_auth_required")
    tokens = auth["tokens"]
    if not isinstance(tokens, dict):
        raise _Unverified("auth_claims_missing")
    payloads = [_token_claims(tokens[name]) for name in ("id_token", "access_token")]
    if any(not isinstance(item.get("iss"), str) or item["iss"].rstrip("/") != _OPENAI_ISSUER for item in payloads):
        raise _Unverified("auth_issuer_unverified")
    provenance = tokens.get("oauth_provenance")
    if provenance is not None and (
        not isinstance(provenance, dict) or not isinstance(provenance.get("issuer"), str)
        or provenance["issuer"].rstrip("/") != _OPENAI_ISSUER
    ):
        raise _Unverified("auth_issuer_unverified")
    claims = [item[_AUTH_CLAIM] for item in payloads]
    account = tokens["account_id"]
    user = claims[0]["chatgpt_user_id"]
    plan = claims[0]["chatgpt_plan_type"]
    if not all(isinstance(value, str) and value for value in (account, user, plan)):
        raise _Unverified("auth_claims_missing")
    if any(
        not isinstance(item, dict) or (
            item.get("chatgpt_account_id"), item.get("chatgpt_user_id"), item.get("chatgpt_plan_type")
        ) != (account, user, plan)
        for item in claims
    ):
        raise _Unverified("auth_claims_conflict")
    return account, user, plan


def _identity_ref(identity: tuple[str, str, str]) -> str:
    # Keep neither tokens nor account/user identifiers in the private binding.
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def _process(pid: int) -> tuple[int, int]:
    if type(pid) is not int or pid <= 1:
        raise _Unverified("cloudcli_process_unavailable")
    data = (Path("/proc") / str(pid) / "stat").read_text().rsplit(")", 1)[1].split()
    return int(data[1]), int(data[19])  # PPID and start time in clock ticks.


def _verified_browser_node_path(raw: str, home: str | None) -> bool:
    """Accept only the user-owned Browser Use Playwright shim directory on NODE_PATH."""
    if not isinstance(raw, str) or not raw or not isinstance(home, str) or not home:
        return False
    home_path = Path(home)
    if not home_path.is_absolute():
        return False
    entries = raw.split(os.pathsep)
    if not entries or any(not item or not Path(item).is_absolute() for item in entries):
        return False
    try:
        home_resolved = home_path.resolve(strict=True)
        cursor = home_resolved
        for part in (".local", "share", "cloudcli-browser", "runtime", "node_modules"):
            cursor = cursor / part
            if cursor.is_symlink():
                return False
            c_stat = cursor.stat()
            if not stat.S_ISDIR(c_stat.st_mode) or c_stat.st_uid != os.getuid():
                return False
            if part in {"runtime", "node_modules"} and (c_stat.st_mode & 0o077):
                return False
        expected = cursor.resolve(strict=True)
        if expected != home_resolved / ".local/share/cloudcli-browser/runtime/node_modules":
            return False
        if any(Path(item).is_symlink() or Path(item).resolve(strict=True) != expected for item in entries):
            return False
        names = {child.name for child in expected.iterdir()}
        if not names <= {"playwright"}:
            return False
        playwright_dir = expected / "playwright"
        if playwright_dir.exists() or playwright_dir.is_symlink():
            if playwright_dir.is_symlink():
                return False
            pw_info = playwright_dir.stat()
            if not stat.S_ISDIR(pw_info.st_mode) or pw_info.st_uid != os.getuid() or (pw_info.st_mode & 0o077):
                return False
            for child in playwright_dir.iterdir():
                if child.is_symlink() or child.name not in {"index.js", "package.json"}:
                    return False
                cinfo = child.stat()
                if not stat.S_ISREG(cinfo.st_mode) or cinfo.st_uid != os.getuid() or (cinfo.st_mode & 0o077):
                    return False
    except OSError:
        return False
    return True


def _environment(pid: int) -> dict[str, str]:
    env = {}
    node_path = None
    seen_monitored = set()
    kept_keys = {
        "HOME", "CODEX_HOME", "PATH", "CODEX_INTERNAL_ORIGINATOR_OVERRIDE",
        "CODEX_CLI_PATH", "CLOUDCLI_CODEX_RESIDENT", "PORT", "SERVER_PORT",
        "HOST", "CLOUDCLI_STATE_DIR", "DATABASE_PATH",
    }
    monitored = kept_keys | {"NODE_PATH"} | _UNSUPPORTED_ENV
    for item in (Path("/proc") / str(pid) / "environ").read_bytes().decode(errors="surrogateescape").split("\0"):
        if not item:
            continue
        key, sep, value = item.partition("=")
        if not sep:
            continue
        if key in monitored:
            if key in seen_monitored:
                raise _Unverified("runtime_environment_override")
            seen_monitored.add(key)
        if key == "NODE_PATH":
            if value:
                node_path = value
            continue
        if key in _UNSUPPORTED_ENV and value:
            raise _Unverified("runtime_environment_override")
        if key in kept_keys:
            env[key] = value
    if node_path is not None:
        if not _verified_browser_node_path(node_path, env.get("HOME")):
            raise _Unverified("runtime_environment_override")
        env["NODE_PATH"] = node_path
    return env


def _codex_home(env: dict[str, str]) -> Path:
    home = Path(env.get("HOME") or ".")
    root = Path(env["CODEX_HOME"]) if env.get("CODEX_HOME") else home / ".codex"
    if not home.is_absolute() or not root.is_absolute():
        raise _Unverified("runtime_home_unverified")
    return root.resolve(strict=True)


def _args(pid: int) -> list[str]:
    args = (Path("/proc") / str(pid) / "cmdline").read_bytes().decode(errors="surrogateescape")
    return args.removesuffix("\0").split("\0")


def _boot() -> str:
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def _file_version(path: Path) -> list[int]:
    info = path.stat()
    return [info.st_dev, info.st_ino, info.st_mtime_ns, info.st_size]


def _safe_config(root: Path, project: Path | None) -> dict:
    # Standard OpenAI ChatGPT file auth is the only verified path. Reject
    # extra configuration layers whose precedence could alter this selection.
    for path in (Path("/etc/codex"), root / "config.local.toml", root / "config.d",
                 root / "managed_config.toml", root / "requirements.toml"):
        if path.exists():
            raise _Unverified("runtime_config_layer_unverified")
    for directory in (project, *project.parents) if project is not None else ():
        layer = directory / ".codex" / "config.toml"
        if layer.exists() and layer.resolve() != root / "config.toml":
            raise _Unverified("project_config_layer_unverified")
    config = root / "config.toml"
    if not config.exists():
        return {}
    with config.open("rb") as stream:
        data = stream.read(_METADATA_LIMIT + 1)
    if len(data) > _METADATA_LIMIT:
        raise _Unverified("runtime_config_size")
    settings = tomllib.loads(data.decode())
    if _UNSUPPORTED_CONFIG.intersection(settings) or settings.get("cli_auth_credentials_store") not in (None, "file"):
        raise _Unverified("runtime_config_override")
    return settings


_RESOLVER = Path("dist-server/server/modules/providers/list/codex/codex-cli.js")


def _instance_environment(env: dict[str, str], *, research_wake=False) -> Path:
    from ..cloudcli import _RESUME_SERVER_VERSIONS, _WAKE_SERVER_VERSIONS

    versions = _WAKE_SERVER_VERSIONS if research_wake else _RESUME_SERVER_VERSIONS

    entry = shutil.which("cloudcli", path=env.get("PATH", ""))
    if not entry:
        raise _Unverified("cloudcli_launch_unverified")
    launcher = Path(entry).resolve(strict=True)
    if launcher.parts[-5:] != ("dist-server", "server", "modules", "cli", "cli.js"):
        raise _Unverified("cloudcli_launch_unverified")
    package = launcher.parents[4]
    with (package / "package.json").open(encoding="utf-8") as stream:
        manifest = json.load(stream)
    if manifest.get("name") != "@cloudcli-ai/cloudcli" or manifest.get("version") not in versions:
        raise _Unverified("cloudcli_instance_version_unverified")
    if os.path.lexists(package / ".env"):
        raise _Unverified("cloudcli_environment_layer_unverified")
    return package


def _instance_facts(env: dict[str, str], *, research_wake=False) -> list:
    from .codex import _ProbeFailure, _probe_binary

    package = _instance_environment(env, research_wake=research_wake)
    bundled = package / "node_modules/@openai/codex/bin/codex.js"
    search = os.pathsep.join(item for item in env.get("PATH", "").split(os.pathsep)
                             if item and Path(item).parts[-2:] != ("node_modules", ".bin"))
    launcher = shutil.which("codex", path=search)
    try:
        binaries = [_probe_binary(str(bundled)).resolve(strict=True)]
        if launcher:
            binaries.append(_probe_binary(launcher).resolve(strict=True))
    except _ProbeFailure:
        raise _Unverified("cloudcli_codex_selection_unverified") from None
    files = [package / _RESOLVER, package / _RESOLVER.with_name("codex-runtime.provider.js"),
             package / "node_modules/@openai/codex-sdk/dist/index.js", *binaries]
    return [[str(path), _file_version(path)] for path in files]


def _verify_resolver(env: dict[str, str], pid: int, binary: Path) -> list:
    facts = _instance_facts(env)
    resolver = Path(facts[0][0]).as_uri()
    safe_env = {key: value for key, value in env.items() if key in {"HOME", "PATH", "CODEX_HOME", "NODE_PATH"}}
    try:
        result = subprocess.run(
            [str(Path(f"/proc/{pid}/exe").resolve(strict=True)), "--input-type=module", "-e",
             "const {resolveCodexCli} = await import(process.argv[1]);"
             "process.stdout.write(resolveCodexCli()?.executablePath ?? '');", resolver],
            env=safe_env, capture_output=True, check=True, timeout=8,
        )
    except (OSError, subprocess.SubprocessError):
        raise _Unverified("cloudcli_codex_selection_unverified") from None
    if not result.stdout or not Path(os.fsdecode(result.stdout)).samefile(binary):
        raise _Unverified("cloudcli_codex_selection_unverified")
    if _instance_facts(env) != facts:
        raise _Unverified("cloudcli_runtime_files_changed")
    return facts


def _port(url: str) -> int:
    origin = urlsplit(url)
    if (origin.scheme != "http" or origin.hostname != "127.0.0.1" or not origin.port
            or origin.username or origin.password or origin.path not in ("", "/")
            or origin.query or origin.fragment):
        raise _Unverified("cloudcli_loopback_required")
    return origin.port


def _service(pid: int, port: int) -> tuple[dict[str, str], list]:
    """Identify this service, its launch generation, and its local HTTP socket."""
    proc = Path("/proc") / str(pid)
    if proc.stat().st_uid != os.getuid():
        raise _Unverified("cloudcli_process_unavailable")
    env = _environment(pid)
    entry = shutil.which("cloudcli", path=env.get("PATH", ""))
    if not entry or len(args := _args(pid)) < 2 or not Path(args[1]).samefile(entry):
        raise _Unverified("cloudcli_launch_unverified")
    binary = Path(os.readlink(proc / "exe"))
    if binary.name not in {"node", "nodejs"}:
        raise _Unverified("cloudcli_launch_unverified")
    sockets = set()
    for fd in (proc / "fd").iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        if target.startswith("socket:["):
            sockets.add(target[8:-1])
    for family, addresses in (
        ("tcp", {"00000000", "0100007F"}),
        ("tcp6", {"00000000000000000000000000000000", "0000000000000000FFFF00000100007F"}),
    ):
        with (proc / "net" / family).open() as stream:
            next(stream)
            for row in stream:
                fields = row.split()
                address, local_port = fields[1].split(":")
                if (fields[3] == "0A" and fields[9] in sockets
                        and int(local_port, 16) == port and address in addresses):
                    return env, [_boot(), pid, _process(pid)[1], _file_version(Path(entry))]
    raise _Unverified("cloudcli_listener_unverified")


def _quota_matches(response: dict, identity: tuple[str, str, str], bucket: str) -> bool:
    from .codex import _bucket_id, _is_empty_auxiliary_rpc_bucket

    main = response.get("rateLimits")
    multi = response.get("rateLimitsByLimitId")
    if (
        response.get("accountId") != identity[0] or not isinstance(main, dict)
        or main.get("limitId") != bucket or main.get("planType") != identity[2]
    ):
        return False
    if multi is None:
        return True
    if not isinstance(multi, dict):
        return False
    effective = set()
    for key, item in multi.items():
        if _bucket_id(key) is None or not isinstance(item, dict) or item.get("limitId") not in (None, key):
            return False
        if key != bucket and _is_empty_auxiliary_rpc_bucket(item, identity[2]):
            continue
        effective.add(key)
    return effective == {bucket}


class CodexBinding:
    def __init__(
        self, path: Path, auth_file: Path, executable: str,
        cloudcli_url: str = "http://127.0.0.1:3001", *, instance_only: bool = False, research_wake=False,
    ):
        self.path = Path(path).expanduser()
        self.auth_file = Path(auth_file).expanduser()
        self.executable = executable
        self.cloudcli_url = cloudcli_url
        self.instance_only = instance_only
        self.research_wake = research_wake

    def _bound_service(self, metadata: dict, version: int) -> tuple[dict, list]:
        original = metadata["service"]
        port = _port(self.cloudcli_url)
        last_reason = None
        try:
            current = _service(original[1], port)
            if current[1] == original:
                return current
            if version == 2 and current[1][3] == original[3]:
                return current
            if version == 2:
                last_reason = "binding_launcher_generation_changed"
        except _Unverified as error:
            if version == 1:
                raise
            if str(error) not in {"cloudcli_process_unavailable", "cloudcli_listener_unverified"}:
                last_reason = str(error)
        except OSError:
            if version == 1:
                raise
        if version == 2:
            # PID numbers can be reused after a reboot. Accept only an owned
            # CloudCLI listener started from the same verified installation.
            for pid_file in sorted((Path.home() / ".pm2/pids").glob("cloudcli-ui-*.pid")):
                try:
                    candidate = int(pid_file.read_text().strip())
                except (OSError, ValueError):
                    continue
                if candidate == original[1]:
                    continue
                try:
                    env, generation = _service(candidate, port)
                except _Unverified as error:
                    if str(error) not in {"cloudcli_process_unavailable", "cloudcli_listener_unverified"}:
                        last_reason = str(error)
                    continue
                except (OSError, ValueError, IndexError):
                    continue
                if generation[3] == original[3]:
                    return env, generation
                last_reason = "binding_launcher_generation_changed"
        raise _Unverified(last_reason or "binding_service_changed")

    def _bound_context(self, metadata: dict, *, recheck_config=False):
        version = metadata.get("version")
        if type(version) is not int or version not in (1, 2) or metadata.get("origin") != self.cloudcli_url:
            raise _Unverified("binding_configuration_changed")
        if self.instance_only and version != 2:
            raise _Unverified("instance_binding_required")
        auth_file = self.auth_file.resolve(strict=True)
        root = auth_file.parent
        if auth_file.name != "auth.json" or str(root) != metadata["codex_home"]:
            raise _Unverified("binding_auth_source_changed")
        project = None
        if version == 1:
            project = Path(metadata["project"])
            if not project.is_dir() or project != project.resolve():
                raise _Unverified("binding_project_changed")
        identity = _identity(auth_file)
        if _identity_ref(identity) != metadata["identity_ref"]:
            raise _Unverified("binding_identity_changed")
        settings = _safe_config(root, project)
        config_file = root / "config.toml"
        config_version = _file_version(config_file) if config_file.exists() else None
        if config_version != metadata["config_version"] and (settings.keys() - _RECHECKABLE_CONFIG):
            raise _Unverified("binding_config_changed")
        env, generation = self._bound_service(metadata, version)
        if _codex_home(env) != root:
            raise _Unverified("binding_service_changed")
        if config_version != metadata["config_version"] and not recheck_config:
            raise _Unverified("binding_config_changed")
        ref = metadata["account_ref"]
        if not isinstance(ref, str) or re.fullmatch(r"local-[0-9a-f]{24}", ref) is None:
            raise _Unverified("binding_scope_invalid")
        return identity, AccountScope("codex", ref, "chatgpt"), (env, generation), config_version

    def _probe_version(self) -> tuple[str, list[int]]:
        from .codex import _ProbeFailure, _probe_binary

        try:
            binary = _probe_binary(self.executable).resolve(strict=True)
        except _ProbeFailure:
            raise _Unverified("binding_probe_unavailable") from None
        return str(binary), _file_version(binary)

    def _verify(self, metadata: dict, *, expected_service=None) -> tuple[tuple[str, str, str], AccountScope]:
        identity, scope, service, _ = self._bound_context(metadata)
        if expected_service is not None and service != expected_service:
            raise _Unverified("binding_service_changed")
        if metadata["version"] == 2 and _instance_facts(
            service[0], research_wake=self.research_wake,
        ) != metadata["instance_files"]:
            raise _Unverified("cloudcli_runtime_files_changed")
        if self._probe_version() != (metadata["binary"], metadata["binary_version"]):
            raise _Unverified("binding_executable_changed")
        return identity, scope

    def instance_status(self) -> str:
        return self.check_instance()[0]

    def check_instance(self, *, refresh_timeout: float | None = None) -> tuple[str, float | None]:
        """Check the binding and optionally renew it for the previously verified account."""
        from .codex import _ProbeFailure

        try:
            meta = _private_json(self.path)
            if meta.get("version") != 2:
                return "instance_binding_required", None
            try:
                self._verify(meta)
            except _Unverified as error:
                if refresh_timeout is None or str(error) not in {
                    "binding_config_changed", "cloudcli_runtime_files_changed",
                }:
                    raise
                meta = self._refresh_instance(meta, refresh_timeout)
            return "verified", meta.get("refreshed_at")
        except _Unverified as error:
            return str(error), None
        except _ProbeFailure as error:
            return error.reason, None
        except FileNotFoundError:
            return "instance_binding_or_service_missing", None
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            return "local_runtime_evidence_unavailable", None

    def _refresh_instance(self, meta: dict, timeout: float) -> dict:
        from .codex import _run_probe

        identity, _, service, config_version = self._bound_context(meta, recheck_config=True)
        env, generation = service
        files = _instance_facts(env)
        previous = meta["instance_files"]
        # Keep trusting only the installation and resolver from the live capture.
        if files[:3] != previous[:3] or [row[0] for row in files] != [row[0] for row in previous]:
            raise _Unverified("cloudcli_runtime_files_changed")
        binary, binary_version = self._probe_version()
        if binary != meta["binary"] or [binary, binary_version] not in files[3:]:
            raise _Unverified("binding_executable_changed")
        config_changed = config_version != meta["config_version"]
        if not config_changed and files == previous:
            self._verify(meta, expected_service=service)
            return meta
        if _verify_resolver(env, generation[1], Path(binary)) != files:
            raise _Unverified("cloudcli_runtime_files_changed")
        auth_file = Path(meta["codex_home"]) / "auth.json"
        if not _quota_matches(_run_probe(binary, auth_file, timeout), identity, meta["bucket"]):
            raise _Unverified("probe_workspace_plan_or_bucket_differs")
        now = time.time()
        updated = dict(meta, service=generation, binary_version=binary_version, instance_files=files,
                       config_version=config_version, refreshed_at=now)
        if config_changed:
            # Older failed rounds may have run with different permission settings.
            updated["captured_at"] = now
        self._verify(updated, expected_service=service)
        _save(self.path, updated, replace_existing=True, previous=meta)
        return updated

    def instance_scope(self) -> AccountScope | None:
        try:
            meta = _private_json(self.path)
            if meta.get("version") == 2:
                return self._verify(meta)[1]
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            pass
        return None

    def check(
        self, model: str | None, *, project_path: str,
        creator_matches: Callable[[str, str], bool] | None = None,
        turn_started_at: float | None = None,
        reported_bucket: str | None = None,
        reported_plan: str | None = None,
    ) -> AccountScope | None:
        try:
            meta = _private_json(self.path)
            project = Path(project_path).resolve(strict=True)
            if (not project.is_dir() or not _CODEX_CLI.fullmatch(model or "")
                    or (turn_started_at is not None and turn_started_at < meta["captured_at"])):
                return None
            if meta.get("version") == 1 and (model != meta["model"] or project != Path(meta["project"])):
                return None
            identity, scope = self._verify(meta)
            if meta["version"] == 2:
                if (creator_matches is None or turn_started_at is None or reported_bucket != meta["bucket"]
                        or reported_plan != identity[2]):
                    return None
                _safe_config(self.auth_file.resolve(strict=True).parent, project)
            if creator_matches is None or creator_matches(identity[0], identity[1]):
                return scope
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            pass
        return None

    def promote_instance(self) -> None:
        """Extend a still-valid host observation, checking the shared account again."""
        from .codex import _run_probe

        meta = _private_json(self.path)
        if meta.get("version") == 2:
            self._verify(meta)
            return
        identity, _ = self._verify(meta)
        env, generation = _service(meta["service"][1], _port(self.cloudcli_url))
        if generation != meta["service"]:
            raise _Unverified("binding_service_changed")
        runtime_files = _verify_resolver(env, generation[1], Path(meta["binary"]))
        if not _quota_matches(_run_probe(self.executable, self.auth_file, 8.0), identity, meta["bucket"]):
            raise _Unverified("probe_workspace_plan_or_bucket_differs")
        self._verify(meta)
        promoted = {key: value for key, value in meta.items() if key not in {"project", "model"}}
        _save(self.path, {**promoted, "version": 2, "instance_files": runtime_files}, replace_existing=True)

    def check_quota(self, response: dict) -> AccountScope | None:
        try:
            meta = _private_json(self.path)
            identity, scope = self._verify(meta)
            if _quota_matches(response, identity, meta["bucket"]):
                return scope
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            pass
        return None

    def verified_account_facts(self) -> tuple[str, str, str, str] | None:
        """Return sanitized (codex_home, identity_ref, bucket, account_ref) when verified."""
        try:
            meta = _private_json(self.path)
            if meta.get("version") != 2:
                return None
            identity, scope = self._verify(meta)
            return meta["codex_home"], _identity_ref(identity), meta["bucket"], scope.account_ref
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            return None

    def same_verified_account(self, other) -> bool:
        if other is None or not hasattr(other, "verified_account_facts"):
            return False
        mine = self.verified_account_facts()
        theirs = other.verified_account_facts()
        return bool(mine and theirs and mine[:3] == theirs[:3])


_FORK_CODEX_DIR = Path("dist-server/server/modules/providers/list/codex")
_FORK_CODEX_MODULES = (
    _FORK_CODEX_DIR / "codex-cli-path.js",
    _FORK_CODEX_DIR / "codex-app-server.client.js",
    _FORK_CODEX_DIR / "codex-runtime.provider.js",
    _FORK_CODEX_DIR / "codex-session-manager.js",
)


def _fork_service(fork_root: Path, port: int) -> tuple[dict[str, str], list]:
    """Verify the fork Node process, its listener, and clean Codex environment."""
    app_dir = fork_root / "app"
    state_dir = fork_root / "state"
    entry = (app_dir / "dist-server/server/index.js").resolve(strict=True)
    marker_path = state_dir / "local-server.json"
    with marker_path.open("rb") as stream:
        marker = json.loads(stream.read(65537))
    if not isinstance(marker, dict):
        raise _Unverified("fork_marker_unverified")
    pid = marker.get("pid")
    if (
        type(pid) is not int or pid <= 1
        or marker.get("host") != "127.0.0.1"
        or marker.get("port") != port
        or marker.get("appRoot") != str(app_dir)
        or marker.get("installMode") != "npm"
    ):
        raise _Unverified("fork_marker_unverified")
    proc = Path("/proc") / str(pid)
    if proc.stat().st_uid != os.getuid():
        raise _Unverified("fork_process_unavailable")
    binary = Path(os.readlink(proc / "exe"))
    if binary.name not in {"node", "nodejs"}:
        raise _Unverified("fork_launch_unverified")
    args = _args(pid)
    if str(entry) not in args and args[0] != f"node {entry}":
        raise _Unverified("fork_launch_unverified")
    env = _environment(pid)
    if (
        env.get("HOST") != "127.0.0.1"
        or env.get("PORT") != str(port)
        or env.get("SERVER_PORT") != str(port)
        or env.get("CLOUDCLI_STATE_DIR") != str(state_dir)
        or env.get("DATABASE_PATH") != str(state_dir / "auth.db")
        or env.get("CODEX_INTERNAL_ORIGINATOR_OVERRIDE")
    ):
        raise _Unverified("runtime_environment_override")
    sockets = set()
    for fd in (proc / "fd").iterdir():
        try:
            target = os.readlink(fd)
        except FileNotFoundError:
            continue
        if target.startswith("socket:["):
            sockets.add(target[8:-1])
    for family, addresses in (
        ("tcp", {"00000000", "0100007F"}),
        ("tcp6", {"00000000000000000000000000000000", "0000000000000000FFFF00000100007F"}),
    ):
        net_path = proc / "net" / family
        if not net_path.exists():
            continue
        with net_path.open() as stream:
            next(stream)
            for row in stream:
                fields = row.split()
                address, local_port = fields[1].split(":")
                if (
                    fields[3] == "0A" and fields[9] in sockets
                    and int(local_port, 16) == port and address in addresses
                ):
                    return env, [_boot(), pid, _process(pid)[1], _file_version(entry)]
    raise _Unverified("fork_listener_unverified")


def _fork_codex_instance_facts(fork_root: Path, binary: Path) -> list:
    from ..cloudcli import _fork_codex_version_supported

    app_dir = (fork_root / "app").resolve(strict=True)
    if os.path.lexists(app_dir / ".env"):
        raise _Unverified("cloudcli_environment_layer_unverified")
    manifest_path = app_dir / "package.json"
    with manifest_path.open(encoding="utf-8") as stream:
        manifest = json.load(stream)
    version = manifest.get("version")
    if manifest.get("name") != "cloudcli" or not _fork_codex_version_supported(version):
        raise _Unverified("fork_codex_requires_upgraded_fork")
    app_server_client = app_dir / (_FORK_CODEX_DIR / "codex-app-server.client.js")
    if not app_server_client.is_file():
        raise _Unverified("fork_codex_runtime_files_missing")
    source_text = app_server_client.read_text(encoding="utf-8", errors="replace")
    if "name: 'cloudcli'" not in source_text and 'name: "cloudcli"' not in source_text:
        raise _Unverified("fork_codex_originator_contract_unverified")
    files = [manifest_path, *(app_dir / rel for rel in _FORK_CODEX_MODULES)]
    bundled_pkg = app_dir / "node_modules/@openai/codex/package.json"
    if bundled_pkg.is_file():
        files.append(bundled_pkg)
    files.append(binary)
    for item in files:
        if not item.is_file():
            raise _Unverified("fork_codex_runtime_files_missing")
    return [[str(path), _file_version(path)] for path in files]


def _verify_fork_resolver(env: dict[str, str], pid: int, fork_root: Path, binary: Path) -> list:
    from .codex import _ProbeFailure, _probe_binary

    facts = _fork_codex_instance_facts(fork_root, binary)
    resolver_uri = (fork_root / "app" / (_FORK_CODEX_DIR / "codex-cli-path.js")).resolve(strict=True).as_uri()
    safe_env = {
        key: value for key, value in env.items()
        if key in {"HOME", "PATH", "CODEX_HOME", "CODEX_CLI_PATH", "NODE_PATH"}
    }
    try:
        result = subprocess.run(
            [
                str(Path(f"/proc/{pid}/exe").resolve(strict=True)),
                "--input-type=module",
                "-e",
                "const {resolveCodexCliLaunchSpec} = await import(process.argv[1]);"
                "const spec = resolveCodexCliLaunchSpec(process.env);"
                "process.stdout.write(JSON.stringify(spec));",
                resolver_uri,
            ],
            env=safe_env,
            capture_output=True,
            check=True,
            timeout=8,
        )
        spec = json.loads(os.fsdecode(result.stdout))
    except (OSError, subprocess.SubprocessError, ValueError):
        raise _Unverified("fork_codex_selection_unverified") from None
    if not isinstance(spec, dict):
        raise _Unverified("fork_codex_selection_unverified")
    prefix = spec.get("prefixArgs")
    if isinstance(prefix, list) and len(prefix) == 1 and isinstance(prefix[0], str) and prefix[0]:
        candidate = prefix[0]
    elif prefix == [] and isinstance(spec.get("command"), str) and spec["command"]:
        candidate = spec["command"]
    else:
        raise _Unverified("fork_codex_selection_unverified")
    try:
        resolved_binary = _probe_binary(candidate).resolve(strict=True)
    except _ProbeFailure:
        raise _Unverified("fork_codex_selection_unverified") from None
    if not resolved_binary.samefile(binary):
        raise _Unverified("fork_codex_selection_unverified")
    if _fork_codex_instance_facts(fork_root, binary) != facts:
        raise _Unverified("fork_codex_runtime_files_changed")
    return facts


class ForkCodexBinding:
    """Independent runtime, auth, resolver, and meter binding for fork (3102) Codex."""

    def __init__(
        self,
        path: Path,
        auth_file: Path,
        executable: str,
        *,
        fork_root: Path | None = None,
        official_binding: CodexBinding | None = None,
        cloudcli_url: str = "http://127.0.0.1:3102",
    ):
        self.path = Path(path).expanduser()
        self.auth_file = Path(auth_file).expanduser()
        self.executable = executable
        self.fork_root = Path(fork_root) if fork_root is not None else Path.home() / "services/cloudcli-antigravity"
        self.official_binding = official_binding
        self.cloudcli_url = cloudcli_url
        self._transient_meta: dict | None = None

    def _probe_version(self) -> tuple[Path, str, list[int]]:
        from .codex import _ProbeFailure, _probe_binary

        try:
            binary = _probe_binary(self.executable).resolve(strict=True)
        except _ProbeFailure:
            raise _Unverified("binding_probe_unavailable") from None
        return binary, str(binary), _file_version(binary)

    def _read_meta(self) -> dict:
        if self.path.exists():
            return _private_json(self.path)
        if self._transient_meta is not None:
            return dict(self._transient_meta)
        raise FileNotFoundError(str(self.path))

    def _live_context(self, *, project: Path | None = None):
        port = _port(self.cloudcli_url)
        auth_file = self.auth_file.resolve(strict=True)
        if auth_file.name != "auth.json":
            raise _Unverified("binding_auth_source_changed")
        root = auth_file.parent
        identity = _identity(auth_file)
        settings = _safe_config(root, project)
        config_file = root / "config.toml"
        config_version = _file_version(config_file) if config_file.exists() else None
        env, generation = _fork_service(self.fork_root, port)
        if _codex_home(env) != root:
            raise _Unverified("binding_service_changed")
        binary_path, binary_str, binary_version = self._probe_version()
        facts = _fork_codex_instance_facts(self.fork_root, binary_path)
        return {
            "root": root,
            "auth_file": auth_file,
            "identity": identity,
            "identity_ref": _identity_ref(identity),
            "settings": settings,
            "config_version": config_version,
            "env": env,
            "generation": generation,
            "binary_path": binary_path,
            "binary_str": binary_str,
            "binary_version": binary_version,
            "instance_files": facts,
        }

    def _verify(self, metadata: dict) -> tuple[tuple[str, str, str], AccountScope]:
        if metadata.get("version") != 2 or metadata.get("origin") != self.cloudcli_url:
            raise _Unverified("binding_configuration_changed")
        ctx = self._live_context()
        if str(ctx["root"]) != metadata.get("codex_home"):
            raise _Unverified("binding_auth_source_changed")
        if ctx["identity_ref"] != metadata.get("identity_ref"):
            raise _Unverified("binding_identity_changed")
        if ctx["config_version"] != metadata.get("config_version"):
            raise _Unverified("binding_config_changed")
        original_service = metadata.get("service")
        if not isinstance(original_service, list) or len(original_service) < 4:
            raise _Unverified("binding_configuration_changed")
        if ctx["generation"][3] != original_service[3]:
            raise _Unverified("binding_launcher_generation_changed")
        if (
            "codex_cli_path" not in metadata
            or "fork_path" not in metadata
            or ctx["env"].get("CODEX_CLI_PATH") != metadata.get("codex_cli_path")
            or ctx["env"].get("PATH") != metadata.get("fork_path")
        ):
            raise _Unverified("fork_codex_runtime_files_changed")
        if ctx["instance_files"] != metadata.get("instance_files"):
            raise _Unverified("fork_codex_runtime_files_changed")
        if (ctx["binary_str"], ctx["binary_version"]) != (metadata.get("binary"), metadata.get("binary_version")):
            raise _Unverified("binding_executable_changed")
        ref = metadata.get("account_ref")
        bucket = metadata.get("bucket")
        if (
            bucket != "codex"
            or not isinstance(ref, str)
            or re.fullmatch(r"local-[0-9a-f]{24}", ref) is None
        ):
            raise _Unverified("binding_scope_invalid")
        return ctx["identity"], AccountScope("codex", ref, "chatgpt")

    def _official_matching_account_ref(self, root_str: str, identity_ref: str) -> str | None:
        if self.official_binding is None:
            return None
        official_facts = self.official_binding.verified_account_facts()
        if official_facts is not None and official_facts[:3] == (root_str, identity_ref, "codex"):
            return official_facts[3]
        try:
            raw = _private_json(self.official_binding.path)
            ref = raw.get("account_ref")
            if (
                raw.get("version") == 2
                and raw.get("codex_home") == root_str
                and raw.get("identity_ref") == identity_ref
                and raw.get("bucket") == "codex"
                and isinstance(ref, str)
                and re.fullmatch(r"local-[0-9a-f]{24}", ref) is not None
            ):
                return ref
        except (OSError, ValueError, TypeError):
            pass
        return None

    def _refresh_or_bootstrap(
        self, previous: dict | None, timeout: float, *, persist: bool = True,
    ) -> dict:
        from .codex import _run_probe

        if self.path.resolve(strict=False).is_relative_to(Path(__file__).resolve().parents[2]):
            raise _Unverified("binding_must_be_outside_repository")
        ctx = self._live_context()
        if ctx["settings"].keys() - _RECHECKABLE_CONFIG:
            raise _Unverified("binding_config_changed")
        if previous is not None:
            if previous.get("version") != 2 or previous.get("origin") != self.cloudcli_url:
                raise _Unverified("binding_configuration_changed")
            if str(ctx["root"]) != previous.get("codex_home"):
                raise _Unverified("binding_auth_source_changed")
            if ctx["identity_ref"] != previous.get("identity_ref"):
                raise _Unverified("binding_identity_changed")
            if previous.get("bucket") != "codex":
                raise _Unverified("binding_scope_invalid")
        verified_files = _verify_fork_resolver(
            ctx["env"], ctx["generation"][1], self.fork_root, ctx["binary_path"],
        )
        if not _quota_matches(
            _run_probe(ctx["binary_str"], ctx["auth_file"], timeout), ctx["identity"], "codex",
        ):
            raise _Unverified("probe_workspace_plan_or_bucket_differs")
        account_ref = self._official_matching_account_ref(str(ctx["root"]), ctx["identity_ref"])
        if account_ref is None and previous is not None:
            prev_ref = previous.get("account_ref")
            if isinstance(prev_ref, str) and re.fullmatch(r"local-[0-9a-f]{24}", prev_ref):
                account_ref = prev_ref
        if account_ref is None:
            account_ref = "local-" + secrets.token_hex(12)
        now = time.time()
        config_changed = previous is None or ctx["config_version"] != previous.get("config_version")
        captured_at = now if config_changed else previous.get("captured_at", now)
        updated = {
            "version": 2,
            "origin": self.cloudcli_url,
            "bucket": "codex",
            "codex_home": str(ctx["root"]),
            "service": ctx["generation"],
            "codex_cli_path": ctx["env"].get("CODEX_CLI_PATH"),
            "fork_path": ctx["env"].get("PATH"),
            "binary": ctx["binary_str"],
            "binary_version": ctx["binary_version"],
            "instance_files": verified_files,
            "config_version": ctx["config_version"],
            "identity_ref": ctx["identity_ref"],
            "account_ref": account_ref,
            "captured_at": captured_at,
            "refreshed_at": now,
        }
        self._verify(updated)
        if persist:
            _save(
                self.path,
                updated,
                replace_existing=True,
                previous=previous if (previous is not None and self.path.exists()) else None,
            )
            self._transient_meta = None
        else:
            self._transient_meta = dict(updated)
        return updated

    def instance_status(self) -> str:
        return self.check_instance()[0]

    def check_instance(
        self, *, refresh_timeout: float | None = None, persist: bool = True,
    ) -> tuple[str, float | None]:
        from .codex import _ProbeFailure

        previous = None
        try:
            try:
                previous = self._read_meta()
            except FileNotFoundError:
                if refresh_timeout is None:
                    # Still surface deterministic structural errors (like legacy 2.29.1) immediately.
                    self._live_context()
                    return "fork_codex_binding_pending_refresh", None
                updated = self._refresh_or_bootstrap(None, refresh_timeout, persist=persist)
                return "verified", updated.get("refreshed_at")
            try:
                self._verify(previous)
                return "verified", previous.get("refreshed_at")
            except _Unverified as error:
                if refresh_timeout is None or str(error) not in {
                    "binding_config_changed",
                    "fork_codex_runtime_files_changed",
                    "binding_launcher_generation_changed",
                    "binding_executable_changed",
                }:
                    raise
                updated = self._refresh_or_bootstrap(previous, refresh_timeout, persist=persist)
                return "verified", updated.get("refreshed_at")
        except _Unverified as error:
            return str(error), None
        except _ProbeFailure as error:
            return error.reason, None
        except FileNotFoundError:
            return "fork_codex_service_missing", None
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            return "local_runtime_evidence_unavailable", None

    def instance_scope(self) -> AccountScope | None:
        try:
            meta = self._read_meta()
            return self._verify(meta)[1]
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            return None

    def verified_account_facts(self) -> tuple[str, str, str, str] | None:
        try:
            meta = self._read_meta()
            identity, scope = self._verify(meta)
            return meta["codex_home"], _identity_ref(identity), meta["bucket"], scope.account_ref
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            return None

    def same_verified_account(self, other) -> bool:
        if other is None or not hasattr(other, "verified_account_facts"):
            return False
        mine = self.verified_account_facts()
        theirs = other.verified_account_facts()
        return bool(mine and theirs and mine[:3] == theirs[:3])

    def check(
        self,
        model: str | None,
        *,
        project_path: str,
        creator_matches: Callable[[str, str], bool] | None = None,
        turn_started_at: float | None = None,
        reported_bucket: str | None = None,
        reported_plan: str | None = None,
    ) -> AccountScope | None:
        try:
            meta = self._read_meta()
            project = Path(project_path).resolve(strict=True)
            if (
                not project.is_dir()
                or not _CODEX_CLI.fullmatch(model or "")
                or creator_matches is None
                or turn_started_at is None
                or turn_started_at < meta["captured_at"]
            ):
                return None
            identity, scope = self._verify(meta)
            if reported_bucket != meta["bucket"] or reported_plan != identity[2]:
                return None
            _safe_config(self.auth_file.resolve(strict=True).parent, project)
            if creator_matches(identity[0], identity[1]):
                return scope
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            pass
        return None

    def check_quota(self, response: dict) -> AccountScope | None:
        try:
            meta = self._read_meta()
            identity, scope = self._verify(meta)
            if _quota_matches(response, identity, meta["bucket"]):
                return scope
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            pass
        return None


def _descendants(pid: int):
    pending = [pid]
    seen = set(pending)
    while pending:
        parent = pending.pop()
        task = Path("/proc") / str(parent) / "task"
        for child_list in task.glob("*/children"):
            try:
                children = child_list.read_text().split()
            except FileNotFoundError:
                continue
            for name in children:
                child = int(name)
                if child not in seen:
                    seen.add(child)
                    pending.append(child)
                    yield child


def _argv_matches(argv: list[str], model: str, project: Path, thread: str) -> bool:
    if argv[1:3] != ["exec", "--experimental-json"]:
        return False
    flags = {}
    args = iter(argv[3:])
    for flag in args:
        if flag == "--skip-git-repo-check":
            continue
        if flag in {"--model", "--sandbox", "--cd", "resume"} and flag not in flags:
            flags[flag] = next(args, "")
        elif flag == "--config":
            override = next(args, "")
            if not re.fullmatch(r'(?:approval_policy|model_reasoning_effort)="[a-z-]+"', override):
                return False
        else:
            return False
    return (flags.get("--model") == model and flags.get("--cd") == str(project)
            and flags.get("resume") == thread)


def _children_for_run(
    service: int, root: Path, binary: Path, model: str, project: Path, thread: str,
) -> list[tuple[int, int]]:
    candidates = []
    for pid in _descendants(service):
        try:
            proc = Path("/proc") / str(pid)
            if (proc.stat().st_uid != os.getuid() or not (proc / "exe").samefile(binary)
                    or not _argv_matches(_args(pid), model, project, thread)):
                continue
            env = _environment(pid)
            if _codex_home(env) != root or env.get("CODEX_INTERNAL_ORIGINATOR_OVERRIDE") != "codex_sdk_ts":
                raise _Unverified("runtime_home_or_origin_unverified")
            candidates.append((pid, _process(pid)[1]))
        except FileNotFoundError:
            continue
    return candidates


def _rollout_bucket(
    root: Path, session: Session, started_ms: int, turn_id: str, identity: tuple[str, str, str],
) -> str:
    rollout = CodexRollout(root)
    with rollout._open(session) as source:
        meta = rollout._header(source, session)
        if (meta.get("originator"), meta.get("model_provider"),
                meta.get("creator_account_id"), meta.get("creator_user_id")) != (
            "codex_sdk_ts", "openai", identity[0], identity[1],
        ):
            raise _Unverified("runtime_rollout_identity_unverified")
        head_end = source.tell()
        end = os.fstat(source.fileno()).st_size
        ceiling = max(1, _ROLLOUT_MAX_SCAN)
        window = min(_ROLLOUT_READ_LIMIT, ceiling)
        while True:
            seek_start = max(head_end, end - window)
            truncated = seek_start > head_end
            source.seek(seek_start)
            remaining = end - seek_start
            if truncated:
                source.seek(seek_start - 1)
                if source.read(1) != b"\n":
                    skipped = source.readline(min(remaining, _MAX_LINE))
                    if not skipped.endswith(b"\n") and len(skipped) < remaining:
                        raise _Unverified("runtime_rollout_frame_invalid")
                    remaining -= len(skipped)
            seen_turn = False
            completed = False
            picked_model = None
            buckets = set()
            saw_post_start_frame = False
            first_ts_ms = None
            while remaining > 0:
                frame = source.readline(min(remaining, _MAX_LINE))
                if not frame:
                    break
                remaining -= len(frame)
                if not frame.endswith(b"\n"):
                    if remaining > 0 or len(frame) >= _MAX_LINE:
                        raise _Unverified("runtime_rollout_frame_invalid")
                    # Trailing partial write while the live turn is still appending.
                    break
                data = json.loads(frame)
                if not isinstance(data, dict):
                    raise _Unverified("runtime_rollout_frame_invalid")
                stamp = datetime.fromisoformat(data["timestamp"])
                if stamp.tzinfo is None:
                    raise _Unverified("runtime_rollout_timestamp_invalid")
                ts_ms = stamp.timestamp() * 1000
                if first_ts_ms is None:
                    first_ts_ms = ts_ms
                if ts_ms < started_ms:
                    continue
                saw_post_start_frame = True
                if data.get("type") not in {"turn_context", "event_msg"}:
                    continue
                payload = data["payload"]
                if not isinstance(payload, dict):
                    raise _Unverified("runtime_rollout_frame_invalid")
                if data["type"] == "event_msg" and payload.get("type") == "task_started":
                    if seen_turn or payload.get("turn_id") != turn_id:
                        raise _Unverified("runtime_rollout_turn_changed")
                    seen_turn = True
                elif not seen_turn or completed:
                    continue
                elif data["type"] == "turn_context" and payload.get("turn_id") == turn_id:
                    picked_model = payload.get("model")
                elif data["type"] == "event_msg" and payload.get("type") == "token_count" and picked_model == session.model:
                    meter = payload.get("rate_limits")
                    if isinstance(meter, dict):
                        lid = meter.get("limit_id")
                        reached = meter.get("rate_limit_reached_type")
                        spend = meter.get("spend_control_reached")
                        if (not isinstance(lid, str) or not _BUCKET.fullmatch(lid)
                                or spend not in (None, False)
                                or (reached is not None and (not isinstance(reached, str)
                                                             or reached not in _KNOWN_REACHED_TYPES
                                                             or reached in _CREDIT_LIMITS | {"spend_control_reached"}))
                                or any(meter.get(w) is not None and not isinstance(meter.get(w), dict)
                                       for w in ("primary", "secondary"))):
                            raise _Unverified("runtime_model_bucket_unverified")
                        if is_empty_auxiliary_rate_limit(meter) and lid not in buckets:
                            if meter.get("plan_type") not in (None, identity[2]):
                                raise _Unverified("runtime_rollout_plan_unverified")
                            continue
                        if meter.get("plan_type") != identity[2]:
                            raise _Unverified("runtime_rollout_plan_unverified")
                        buckets.add(lid)
                elif data["type"] == "event_msg" and payload.get("type") in {"task_complete", "turn_aborted"}:
                    if payload.get("turn_id") != turn_id:
                        raise _Unverified("runtime_rollout_turn_changed")
                    if payload.get("type") == "turn_aborted" or payload.get("error") is not None:
                        raise _Unverified("runtime_turn_unsuccessful")
                    completed = True
            if truncated and not seen_turn and (first_ts_ms is None or first_ts_ms >= started_ms - 2000):
                if window < ceiling:
                    window = min(ceiling, max(window * 4, _ROLLOUT_READ_LIMIT))
                    continue
                if saw_post_start_frame:
                    raise _Unverified("runtime_rollout_turn_exceeds_scan_limit")
            break
    if session.model and picked_model == session.model and buckets == {"codex"}:
        return "codex"
    if not completed and not buckets:
        raise _WaitingForMeter("runtime_rollout_meter_pending")
    raise _Unverified("runtime_model_bucket_unverified")


def _capture(binding: CodexBinding, service_pid: int, app_id: str, deadline: float) -> dict:
    from ..auth import user_credential
    from ..cloudcli import CloudCLIClient
    from .codex import _probe_binary, _run_probe

    _process(service_pid)
    env, generation = _service(service_pid, _port(binding.cloudcli_url))
    root = _codex_home(env)
    auth_file = binding.auth_file.resolve(strict=True)
    if auth_file != root / "auth.json":
        raise _Unverified("runtime_home_differs_from_probe")
    binary = _probe_binary(binding.executable).resolve(strict=True)
    binary_version = _file_version(binary)
    token, _ = user_credential()
    if not token:
        raise _Unverified("cloudcli_user_auth_required")
    client = CloudCLIClient(binding.cloudcli_url, token)
    client._authenticated_user()
    active = client._running()
    running = active.get(app_id)
    if running is None:
        raise _WaitingForRun("awaiting_foreground_codex_run")
    session = client._session(app_id, active)
    if (running.provider != "codex" or not running.started_ms
            or running.background_only or running.background_active or running.external
            or not session or session.provider != "codex" or not session.running
            or not _THREAD_ID.fullmatch(session.provider_id or "")
            or not _CODEX_CLI.fullmatch(session.model or "")):
        raise _Unverified("exact_foreground_codex_run_required")
    project = Path(session.project_path).resolve(strict=True)
    _safe_config(root, project)
    auth_version = _file_version(auth_file)
    identity = _identity(auth_file)
    children = _children_for_run(service_pid, root, binary, session.model, project, session.provider_id)
    if len(children) != 1:
        raise _Unverified("exact_resumed_codex_child_required")
    child, started = children[0]
    # Record only id/route observations. If credentials or config files change
    # during the observed run, the on-disk auth cannot describe its launch.
    boot_age = float(Path("/proc/uptime").read_text().split()[0])
    now = time.time()
    child_start = now - boot_age + started / os.sysconf("SC_CLK_TCK")
    if auth_file.stat().st_ctime > child_start - 1:
        raise _Unverified("auth_changed_since_child_launch")
    config_file = root / "config.toml"
    config_version = _file_version(config_file) if config_file.exists() else None
    if config_version and config_file.stat().st_ctime > child_start - 1:
        raise _Unverified("config_changed_since_child_launch")
    # Capture the exact live child and turn while they still exist. Quota
    # telemetry can arrive in the final frames of that very same turn.
    turn = CodexRollout(root).latest(session)
    if (not turn or turn.status != "running" or turn.model != session.model
            or not 0 <= turn.started_at - running.started_ms / 1000 <= 120):
        raise _Unverified("live_rollout_turn_unverified")
    updated = client._running().get(app_id)
    if not updated or updated.started_ms != running.started_ms or _process(child)[1] != started:
        raise _Unverified("runtime_changed_before_turn_capture")
    while True:
        try:
            bucket = _rollout_bucket(root, session, running.started_ms, turn.turn_id, identity)
        except _WaitingForMeter:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(0.25, remaining))
        else:
            break

    result = _run_probe(binding.executable, auth_file, 8.0)
    if not _quota_matches(result, identity, bucket):
        raise _Unverified("probe_workspace_plan_or_bucket_differs")
    current = client.session_state(app_id)
    if (current is None or current.archived is not False
            or (current.provider, current.provider_id, current.project_path, current.model) !=
                (session.provider, session.provider_id, session.project_path, session.model)
            or _file_version(auth_file) != auth_version or _file_version(binary) != binary_version
            or _service(service_pid, _port(binding.cloudcli_url))[1] != generation
            or (_file_version(config_file) if config_file.exists() else None) != config_version):
        raise _Unverified("runtime_changed_during_capture")
    _rollout_bucket(root, session, running.started_ms, turn.turn_id, identity)
    _safe_config(root, project)
    return {
        "version": 1, "origin": binding.cloudcli_url, "project": str(project),
        "model": session.model, "bucket": bucket, "codex_home": str(root),
        "service": generation, "binary": str(binary), "binary_version": binary_version,
        "config_version": config_version,
        "identity_ref": _identity_ref(identity), "account_ref": "local-" + secrets.token_hex(12),
        "captured_at": time.time(),
    }


def _save(path: Path, metadata: dict, *, replace_existing: bool = False, previous: dict | None = None) -> None:
    if path.resolve().is_relative_to(Path(__file__).resolve().parents[2]):
        raise _Unverified("binding_must_be_outside_repository")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        if previous is not None and _private_json(path) != previous:
            raise _Unverified("binding_changed_during_refresh")
        with NamedTemporaryFile("w", dir=path.parent, delete=False) as stream:
            temporary = Path(stream.name)
            try:
                json.dump(metadata, stream)
                stream.flush()
                os.fsync(stream.fileno())
                if replace_existing:
                    os.replace(temporary, path)
                else:
                    os.link(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)
    finally:
        os.close(directory)


def main(argv: list[str] | None = None) -> int:
    from ..cloudcli import CloudCLIError
    from .codex import _ProbeFailure

    parser = argparse.ArgumentParser(description="Verify the host's CloudCLI Codex subscription account.")
    parser.add_argument("--service-pid", type=int)
    parser.add_argument("--app-id")
    scope = parser.add_mutually_exclusive_group()
    scope.add_argument("--promote-instance", action="store_true", help="Promote a still-valid saved host binding")
    scope.add_argument("--instance", action="store_true", help="Capture a new instance binding")
    parser.add_argument("--cloudcli-url", default="http://127.0.0.1:3001")
    parser.add_argument("--binding", type=Path, default=DEFAULT_BINDING_FILE)
    parser.add_argument("--auth-file", type=Path, default=Path.home() / ".codex" / "auth.json")
    parser.add_argument("--executable", default="codex")
    parser.add_argument("--write", action="store_true")
    parser.add_argument("--wait-seconds", type=int, default=0, metavar="0-60")
    args = parser.parse_args(argv)
    if not 0 <= args.wait_seconds <= 60:
        parser.error("--wait-seconds must be between 0 and 60")
    binding = CodexBinding(args.binding, args.auth_file, args.executable, args.cloudcli_url)
    if args.promote_instance:
        try:
            binding.promote_instance()
        except _Unverified as error:
            print("unverified", str(error))
            return 1
        except _ProbeFailure as error:
            print("unverified", error.reason)
            return 1
        except (OSError, ValueError, KeyError, IndexError, TypeError, RecursionError):
            print("unverified local_runtime_evidence_unavailable")
            return 1
        print("verified codex_chatgpt_instance saved")
        return 0
    if args.service_pid is None or not args.app_id:
        parser.error("live capture requires --service-pid and --app-id")
    deadline = time.monotonic() + args.wait_seconds
    evidence_failure = None
    while True:
        try:
            metadata = _capture(binding, args.service_pid, args.app_id, deadline)
            if args.instance:
                env, generation = _service(args.service_pid, _port(binding.cloudcli_url))
                if generation != metadata["service"]:
                    raise _Unverified("binding_service_changed")
                runtime_files = _verify_resolver(env, args.service_pid, Path(metadata["binary"]))
                metadata = {key: value for key, value in metadata.items() if key not in {"project", "model"}}
                metadata["version"] = 2
                metadata["instance_files"] = runtime_files
        except _WaitingForRun as error:
            reason = evidence_failure or str(error)
        except _Unverified as error:
            evidence_failure = reason = str(error)
        except _ProbeFailure as error:
            evidence_failure = reason = error.reason
        except (OSError, ValueError, CloudCLIError, KeyError, IndexError, TypeError, OverflowError, RecursionError):
            evidence_failure = reason = "local_runtime_evidence_unavailable"
        else:
            break
        wait = min(1, deadline - time.monotonic())
        if wait <= 0:
            print("unverified", reason)
            return 1
        time.sleep(wait)
    if args.write:
        try:
            _save(binding.path, metadata, replace_existing=args.instance)
        except FileExistsError:
            print("unverified binding_already_exists")
            return 1
        except _Unverified as error:
            print("unverified", str(error))
            return 1
        except OSError:
            print("unverified binding_write_unavailable")
            return 1
    reason = "codex_chatgpt_instance" if args.instance else "codex_chatgpt_workspace_plan_model_bucket"
    print("verified", reason, "saved" if args.write else "read_only")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
