"""Interactive login and renewal for CloudCLI's official user JWT."""
from getpass import GetPassWarning, getpass
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit
import os
import re
import stat
import warnings

from .config import ConfigError, credential

DEFAULT_TOKEN_FILE = Path("~/.config/cloudcli-autoresume/cloudcli.jwt").expanduser()
ANTIGRAVITY_TOKEN_FILE = DEFAULT_TOKEN_FILE.with_name("antigravity.jwt")
_JWT = re.compile(r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+")


def valid_jwt(value: object) -> bool:
    return isinstance(value, str) and len(value) <= 8192 and _JWT.fullmatch(value) is not None


def user_credential() -> tuple[str | None, Path | None]:
    if os.environ.get("CLOUDCLI_USER_TOKEN") or os.environ.get("CLOUDCLI_USER_TOKEN_FILE"):
        filename = os.environ.get("CLOUDCLI_USER_TOKEN_FILE")
        return credential("CLOUDCLI_USER_TOKEN"), Path(filename).expanduser() if filename else None
    if DEFAULT_TOKEN_FILE.exists() or DEFAULT_TOKEN_FILE.is_symlink():
        return credential("CLOUDCLI_USER_TOKEN", default_file=DEFAULT_TOKEN_FILE), DEFAULT_TOKEN_FILE
    return None, None


def save_token(path: Path, jwt: str, *, previous: str | None = None) -> None:
    if not valid_jwt(jwt):
        raise ConfigError("cloudcli_invalid_jwt_response")
    temporary = None
    try:
        if path.resolve().is_relative_to(Path(__file__).resolve().parents[1]) and (
            Path(__file__).resolve().parents[1] / ".git"
        ).exists():
            raise ConfigError("cloudcli_jwt_file_inside_repository")
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        info = path.parent.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o022:
            raise ConfigError("cloudcli_jwt_directory_permissions")
        if path.exists() or path.is_symlink():
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise ConfigError("cloudcli_jwt_file_permissions")
        if previous is not None:
            # A fresh operator login may already have replaced the old token.
            if not path.is_file() or path.read_text(encoding="utf-8").strip() != previous:
                return
        with NamedTemporaryFile(mode="w", encoding="ascii", dir=path.parent,
                                prefix=".cloudcli-jwt-", delete=False) as stream:
            temporary = Path(stream.name)
            stream.write(jwt + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        temporary = None
    except (OSError, UnicodeError):
        raise ConfigError("cloudcli_jwt_file_write_failed") from None
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def interactive_login(client, url: str, *, token_file: Path | None = None) -> None:
    if urlsplit(url).hostname not in {"127.0.0.1", "::1"}:
        raise ConfigError("cloudcli_login_requires_loopback")
    try:
        username = input("CloudCLI 用户名: ").strip()
        with warnings.catch_warnings():
            warnings.simplefilter("error", GetPassWarning)
            password = getpass("CloudCLI 密码: ")
    except (EOFError, KeyboardInterrupt, GetPassWarning):
        raise ConfigError("cloudcli_login_requires_interactive_terminal") from None
    if not username or not password:
        raise ConfigError("cloudcli_login_credentials_required")
    save_token(token_file or DEFAULT_TOKEN_FILE, client.login(username, password))
