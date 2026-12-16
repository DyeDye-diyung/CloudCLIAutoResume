"""Local JSON state and Linux process locks."""

from contextlib import contextmanager
from copy import deepcopy
import fcntl
import json
import os
from pathlib import Path
import stat
import tempfile
import time


class StateError(RuntimeError):
    """The state could not be used safely."""


_COLLECTIONS = (
    "cursors",
    "tasks",
    "quota_groups",
    "notification_outbox",
    "snapshots",
    "discovery",
)


def _make_private_directory(path):
    try:
        path.mkdir(mode=0o700)
    except FileNotFoundError:
        _make_private_directory(path.parent)
        path.mkdir(mode=0o700, exist_ok=True)
    except FileExistsError:
        if not path.is_dir():
            raise


def _reject_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def _validate(state):
    if not isinstance(state, dict):
        raise StateError("state root must be a JSON object")
    version = state.get("schema_version")
    if type(version) is not int or version != 1:
        raise StateError("unsupported state schema version")
    for collection in _COLLECTIONS:
        if not isinstance(state.get(collection), dict):
            raise StateError(f"state field {collection} must be a JSON object")


class StateStore:
    def __init__(self, directory: Path):
        self.directory = Path(directory)
        self.path = self.directory / "state.json"

    @contextmanager
    def _lock(self, name, mode, *, retries=0, retry_delay=0.025):
        try:
            _make_private_directory(self.directory)
            info = self.directory.stat(follow_symlinks=False)
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
                raise StateError("state directory must be private and owned by the current user")
            descriptor = os.open(self.directory / name, os.O_CREAT | os.O_RDWR, 0o600)
            try:
                attempt = 0
                while True:
                    try:
                        fcntl.flock(descriptor, mode)
                        break
                    except BlockingIOError:
                        if attempt >= retries:
                            raise
                        attempt += 1
                        time.sleep(retry_delay)
            except BaseException:
                os.close(descriptor)
                raise
        except BlockingIOError as exc:
            raise StateError("another daemon holds the state directory lock") from exc
        except OSError as exc:
            raise StateError("cannot lock the state directory") from exc
        try:
            yield
        finally:
            os.close(descriptor)

    def daemon_lock(self):
        return self._lock("daemon.lock", fcntl.LOCK_EX | fcntl.LOCK_NB, retries=6, retry_delay=0.025)

    def is_daemon_running(self) -> bool:
        lock_path = self.directory / "daemon.lock"
        try:
            info = lock_path.lstat()
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid():
                return False
            descriptor = os.open(lock_path, os.O_RDONLY)
        except OSError:
            return False
        try:
            try:
                fcntl.flock(descriptor, fcntl.LOCK_SH | fcntl.LOCK_NB)
            except BlockingIOError:
                return True
            except OSError:
                return False
            try:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
            except OSError:
                pass
            return False
        finally:
            os.close(descriptor)

    def read(self) -> dict:
        with self._lock("state.lock", fcntl.LOCK_SH):
            return self._read()

    @contextmanager
    def edit(self):
        with self._lock("state.lock", fcntl.LOCK_EX):
            before = self._read()
            state = deepcopy(before)
            yield state
            _validate(state)
            if state != before:
                self._write(state)

    def _read(self):
        try:
            with self.path.open(encoding="utf-8") as stream:
                state = json.load(stream, parse_constant=_reject_constant)
        except FileNotFoundError:
            return {"schema_version": 1, **{name: {} for name in _COLLECTIONS}}
        except (OSError, ValueError, RecursionError) as exc:
            raise StateError("cannot read state JSON") from exc
        _validate(state)
        return state

    def _write(self, state):
        temporary_path = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.directory,
                prefix=".state-",
                delete=False,
            ) as stream:
                temporary_path = Path(stream.name)
                json.dump(state, stream, ensure_ascii=False, allow_nan=False)
                stream.write("\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary_path, self.path)
            temporary_path = None
            descriptor = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
        except (OSError, ValueError, TypeError, RecursionError) as exc:
            raise StateError("cannot persist state JSON") from exc
        finally:
            if temporary_path is not None:
                try:
                    temporary_path.unlink(missing_ok=True)
                except OSError:
                    pass
