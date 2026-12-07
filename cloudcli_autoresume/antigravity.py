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
    AntigravityAdapter, EVIDENCE_GAPS, FORK_URL, ForkRuntime, inspect_native, inspect_session,
)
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
        agy_changed = previous["agy_generation"] != facts["agy_generation"]
        fork_changed = previous["fork_generation"] != facts["fork_generation"]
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


def _runtime_diagnostic(state, facts):
    return {
        "fork_runtime": facts["status"], "fork_version": facts.get("fork_version"),
        "agy_version": facts.get("agy_version"),
        "runtime_change": state.get("fork_last_change", {}).get("kind"),
        "binding": "unverified", "account_scope": None, "auto_ready": False,
        "evidence_gaps": EVIDENCE_GAPS,
        "instance_quarantined": bool(state.get("fork_quarantined")),
    }


def _annotate(batch, runtime):
    events = []
    mappings = {}
    for event in batch.events:
        session = event.session
        if session.app_id not in mappings:
            mappings[session.app_id] = inspect_native(runtime.native_root, session)["mapping"]
        reason = mappings[session.app_id]
        if reason == "matched":
            reason = EVIDENCE_GAPS[2]
        events.append(replace(event, session=replace(session, settings_reason=reason)))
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
    live_notice = mode == "auto" and config.wechat_enabled
    diagnostic = {}
    try:
        with store.daemon_lock():
            scheduler = Scheduler(store, config, {}, lambda _: None)
            if mode == "auto":
                scheduler.start_auto()
            while not stop.is_set():
                now = time.monotonic()
                if now >= next_runtime:
                    facts = runtime.inspect(public)
                    with store.edit() as state:
                        change = record_runtime(state, facts, time.time(), live_notice=live_notice)
                        diagnostic = _runtime_diagnostic(state, facts)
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
                        scheduler.adapters["antigravity"] = AntigravityAdapter(client)
                        quota.invalidate()
                    batch = client.poll(store.read()["cursors"])
                    batch.discovery.update(diagnostic, instance="antigravity", mode=mode,
                                           effective_mode="observe", quota_refresh_pending=quota.next_read == 0)
                    scheduler.record_observations(_annotate(batch, runtime))
                    if not stop.is_set():
                        quota.poll(store, once=once)
                except (CloudCLIError, ConfigError, OSError) as error:
                    reason = str(error) if isinstance(error, (CloudCLIError, ConfigError)) else "antigravity_io_unavailable"
                    with store.edit() as state:
                        state["discovery"].update(diagnostic, instance="antigravity", mode=mode,
                                                  effective_mode="observe", connection=reason)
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
                stop.wait(config.poll_interval)
    finally:
        public.close()
        if client:
            client.close()


def _send_notice(content):
    return send_wechat("CloudCLIAutoResume · Antigravity", content)


class _QuotaObserver:
    """Keep the fork's slower read-only quota call off its WebSocket poll loop."""

    def __init__(self, config):
        self.config = config
        self.generation = self.failures = 0
        self.next_read = 0
        self.result = None

    def invalidate(self):
        self.generation += 1
        self.next_read = 0

    def _read(self, result, generation):
        client = None
        try:
            client = fork_client(self.config, authenticated=True)
            snapshot = AntigravityAdapter(client).read_quota()
        except (CloudCLIError, ConfigError, OSError):
            snapshot = None
        finally:
            if client:
                client.close()
        result.put((generation, snapshot))

    def poll(self, store, *, once):
        if self.result is None and time.monotonic() >= self.next_read:
            self.result = Queue(maxsize=1)
            arguments = (self.result, self.generation)
            if once:
                self._read(*arguments)
            else:
                Thread(target=self._read, args=arguments, name="antigravity-quota", daemon=True).start()
        if self.result is None:
            return
        try:
            generation, snapshot = self.result.get_nowait()
        except Empty:
            return
        self.result = None
        if generation != self.generation:
            return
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


def fork_worker(config, store, once, mode, stop):
    try:
        observe_fork(config, store, once, mode, stop)
    except (CloudCLIError, ConfigError, OSError, StateError) as error:
        LOG.error("Antigravity 观察暂停 [%s]", type(error).__name__)


def check_fork(config, store, query_quota, session_id=None):
    runtime, public = ForkRuntime(), fork_client(config)
    client = None
    try:
        facts = runtime.inspect(public)
        state = store.read()
        record_runtime(state, facts, time.time())
        result = {"instance": "antigravity", "origin": FORK_URL, "effective_mode": "observe",
                  **_runtime_diagnostic(state, facts)}
        if facts["status"] not in {"verified", "fork_process_unavailable"} or result["instance_quarantined"]:
            return result
        if not ANTIGRAVITY_TOKEN_FILE.exists():
            result["cloudcli"] = {"connection": "antigravity_cloudcli_login_required"}
            return result
        client = fork_client(config, authenticated=True)
        result["cloudcli"] = client.check()
        adapter = AntigravityAdapter(client)
        result["agy_auth"] = adapter.inspect_auth()
        if session_id is not None:
            result["session"] = inspect_session(client, runtime, session_id)
        if query_quota:
            result["quota"] = asdict(adapter.read_quota())
        return result
    except (CloudCLIError, ConfigError) as error:
        return {**result, "cloudcli": {"connection": str(error)}}
    finally:
        public.close()
        if client:
            client.close()
