"""One-shot continuations for explicit colab-wake.v1 registrations."""
from dataclasses import asdict, replace
from datetime import datetime
import json
from pathlib import Path
import re
import subprocess
import time
from uuid import UUID

from .antigravity import (
    build_codex_adapter, build_fork_codex_binding, build_official_codex_binding,
    fork_client, fork_store, reconcile_peer_codex_session_with_baseline,
)
from .auth import user_credential
from .cloudcli import CloudCLIClient
from .providers.antigravity import ForkRuntime
from .providers.recovery import CodexRecovery
from .providers.rollout import FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN
from .scheduler import COMPATIBLE_SETTINGS, Scheduler, session_from_record

CONTROL = Path("/home/research/workspace/projects/AutoResearch/bin/researchctl")
OFFICIAL, FORK = "production_codex", "fork_codex"
SCHEMA = "colab-wake.v1"
REQUEST = re.compile(r"wake-[0-9a-f]{32}")
IDENTIFIER = re.compile(r"[a-z][a-z0-9_-]{0,63}")
DONE = {"confirmed", "cancelled"}
SENT = {"intent", "unknown"}


class Hold(Exception):
    def __init__(self, reason, status="waiting"):
        self.reason, self.status = reason, status


def read_control(root, *args):
    if str(Path(root).resolve(strict=True)) != root:
        raise Hold("root_unavailable")
    result = subprocess.run(
        [str(CONTROL), "--root", root, *args], cwd=CONTROL.parents[1],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        timeout=5, check=True,
    )
    response = json.loads(result.stdout)
    data = response["data"]
    if (response.get("ok") is not True or data.get("schema_version") != SCHEMA
            or data.get("runtime_root") != root):
        raise Hold("research_response_unverified")
    return data


def identity(root, view):
    origin = view["origin"]
    if origin.get("provider") == "antigravity":
        raise Hold("antigravity_native_origin_unavailable")
    if (view["schema_version"] != SCHEMA or view["runtime_root"] != root
            or view["purpose"] != "continue_research" or view["dispatch_status"] != "UNKNOWN"
            or view["target_kind"] not in ("task", "group")
            or not REQUEST.fullmatch(view["request_id"])
            or not IDENTIFIER.fullmatch(view["project_id"]) or not IDENTIFIER.fullmatch(view["target_id"])
            or not re.fullmatch(r"evt-[0-9a-f]{32}", view["created_event_id"])
            or type(view["created_seq"]) is not int or type(view["registered_seq"]) is not int
            or not 0 < view["created_seq"] < view["registered_seq"]
            or view["launch"] not in ("RUNNING_SYSTEMD_USER", "RUNNING_DETACHED",
                                      "ALREADY_RUNNING", "COMPLETED_QUICKLY")
            or origin["provider"] != "codex" or origin["source"] != "CODEX_THREAD_ID+rollout"
            or origin["verification"] != "SIDECAR_REQUIRED"
            or any(origin[k] is not None for k in ("entry", "web_project_id", "web_session_id", "run_id"))):
        raise Hold("registration_unverified")
    registered = datetime.fromisoformat(view["registered_at"])
    thread, turn = origin["native_thread_id"], origin["turn_id"]
    if (not registered.tzinfo or str(UUID(thread)) != thread or UUID(thread).version != 7
            or str(UUID(turn)) != turn or UUID(turn).int == 0):
        raise Hold("native_origin_unverified")
    return dict(root=root, thread=thread, turn=turn, registered=registered.timestamp(),
                **{k: view[k] for k in ("request_id", "project_id", "target_kind", "target_id",
                                        "created_event_id", "created_seq", "registered_seq", "launch")})


def ready(view):
    if view["request_status"] in ("SUPERSEDED", "INVALIDATED", "CANCELLED"):
        raise Hold("research_" + view["request_status"].lower(), "cancelled")
    if view["request_status"] != "REGISTERED":
        raise Hold("registration_unverified")
    return (view["ready"] is True and view["target_status"] == "COMPLETE"
            and view["reason"]["code"] == "RESEARCH_READY")


def message(reg):
    return (
        "AutoResearch 已登记的 Colab 任务已完成。请按原运行根、课题、任务或实验组和请求编号核对最新状态，"
        "读取 workflow、research-handoff 及正式结果记录。在原有授权范围内继续此前未完成的科研工作。"
        "已完成实验不得重提，未知结果先对账。遇到科研、资源、认证或系统权限审批时暂停。"
        "若请求已被取消、替代或处理，停止接续。\n"
        f"root={reg['root']} project={reg['project_id']} {reg['target_kind']}={reg['target_id']} "
        f"request_id={reg['request_id']}"
    )


def cancel_wake(store, rid):
    with store.edit() as state:
        job = state.get("wakes", {}).get(rid)
        if not job or job["status"] in DONE | SENT:
            return False
        job.update(status="cancelled", reason="local_cancel")
        return True


def _connections(config):
    # Independent short-lived clients keep the observation sockets and credentials separate.
    runtime = ForkRuntime()
    official = CloudCLIClient(config.cloudcli_url, token=user_credential()[0],
                              timeout=config.cloudcli_timeout, research_wake=True)
    fork = fork_client(config, authenticated=True,
                       exclude_session=lambda app: runtime.is_orchestrated_worker(app, on_unknown=True))
    binding = build_official_codex_binding(config, research_wake=True)
    other = build_fork_codex_binding(config, official_binding=binding)
    auth = Path(config.codex_auth_file).expanduser()
    return {
        entry: (CodexRecovery(client, auth, own, allowed_origins=(origin,),
                              peer_origins_provider=lambda p=peer_origin: (
                                  (p,) if binding.same_verified_account(other) else ())),
                build_codex_adapter(config, own))
        for entry, client, own, origin, peer_origin in (
            (OFFICIAL, official, binding, OFFICIAL_CODEX_ORIGIN, FORK_CODEX_ORIGIN),
            (FORK, fork, other, FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN),
        )
    }


class WakePoll:
    def __init__(self, config, store, mode, stop, *, clock=time.time):
        self.config, self.store, self.mode, self.stop = config, store, mode, stop
        self.clock = clock
        self.stores = {OFFICIAL: store, FORK: fork_store(store)}
        self.scheduler = Scheduler(store, config, {}, None, peer_store=self.stores[FORK])
        self.connections = None
        self.preview = mode in ("observe", "dry-run")
        self.report = {"mode": mode, "entries": config.wake_entries, "roots": {},
                       "fork_antigravity": "manual_only_no_v1_origin", "preview": {}}

    def _clients(self, entry):
        if not self.config.antigravity_enabled or self.config.cloudcli_url != "http://127.0.0.1:3001":
            raise Hold("dual_entry_required")
        if not self.connections:
            self.connections = _connections(self.config)
        recovery, adapter = self.connections[entry]
        peer = self.connections[FORK if entry == OFFICIAL else OFFICIAL][0].client
        return recovery, adapter, peer

    def _save(self, job, status, reason):
        job.update(status=status, reason=reason)
        rid = job["registration"]["request_id"]
        if self.preview:
            self.report["preview"][rid] = dict(status=status, reason=reason, entry=job.get("entry"))
            return
        with self.store.edit() as state:
            jobs = state.setdefault("wakes", {})
            current = jobs.get(rid, {})
            if current.get("status") in DONE:
                return
            if current.get("status") in SENT and status not in SENT | {"confirmed"}:
                return
            jobs[rid] = job

    def _status(self, reg):
        view = read_control(reg["root"], "external-colab-wake-status", reg["project_id"],
                            "--request-id", reg["request_id"])
        if identity(reg["root"], view) != reg:
            raise Hold("registration_changed")
        return view

    def _locate(self, job):
        reg = job["registration"]
        candidates = []
        for entry, store in self.stores.items():
            runs = store.read().get("wake_runs", {})
            if entry == job.get("entry") and job["app"] in runs:
                if runs[job["app"]]["run_id"] != job["run_id"]:
                    raise Hold("web_run_replaced", "cancelled")
            for app, row in runs.items():
                if row["provider_id"] != reg["thread"]:
                    continue
                if row["started"] > reg["registered"]:
                    raise Hold("newer_web_run", "cancelled")
                if row.get("ended", self.clock()) >= reg["registered"]:
                    candidates.append((entry, app, row))
        if candidates:
            # A lost terminal from an old run cannot own a turn that starts
            # more than 120s later (the native run correlation bound).
            newest = max(row["started"] for _, _, row in candidates)
            candidates = [item for item in candidates if item[2]["started"] >= newest - 120]
        if len(candidates) != 1:
            raise Hold("foreground_run_unverified")
        entry, app, row = candidates[0]
        if entry not in self.config.wake_entries:
            raise Hold("entry_disabled")
        if self.mode == "resume" and app not in self.config.resume_session_ids:
            raise Hold("test_session_not_allowed")
        if job.get("entry", entry) != entry or job.get("app", app) != app or job.get("run_id", row["run_id"]) != row["run_id"]:
            raise Hold("web_origin_changed", "cancelled")
        job.update(entry=entry, app=app, run_id=row["run_id"])
        if row["kind"] in ("failed", "cancelled"):
            raise Hold("web_turn_" + row["kind"], "cancelled")
        if not row["valid"]:
            raise Hold("foreground_coverage_incomplete")
        return row

    def _session(self, job):
        row = self._locate(job)
        reg, app = job["registration"], job["app"]
        recovery, adapter, peer = self._clients(job["entry"])
        client = recovery.client
        if client.is_orchestrated_worker(app):
            raise Hold("worker_or_identity_unverified")
        current = client.session_state(app)
        if not current or current.archived or current.provider != "codex" or any(
            getattr(current, k) != row[k] for k in
            ("project_id", "project_path", "provider_id", "model", "effort", "permission_mode")
        ):
            raise Hold("web_session_or_settings_changed", "cancelled")
        turn, issue = recovery.rollout.latest_with_issue(current)
        if not turn:
            raise Hold(issue or "native_turn_unverified")
        if turn.turn_id != reg["turn"]:
            raise Hold("newer_native_turn", "cancelled")
        if not row["started"] <= turn.started_at <= min(row["started"] + 120, reg["registered"]):
            raise Hold("run_time_mismatch")
        if turn.status in ("failed", "cancelled"):
            raise Hold("native_turn_" + turn.status, "cancelled")
        if turn.status != "completed" or row["kind"] != "completed":
            raise Hold("waiting_for_turn_end")
        turn = recovery.rollout.terminal_for_run(current, row["started"], row["ended"])
        if (not turn or turn.turn_id != reg["turn"] or turn.status != "completed"
                or turn.finished_at < reg["registered"]):
            raise Hold("native_terminal_unverified")
        if current.running or current.background_active:
            raise Hold("web_session_active", "cancelled")
        if current.running is not False or current.background_active is not False or current.archived is not False:
            raise Hold("web_idle_unverified")
        captured = job.get("peer") or row.get("peer")
        if captured and captured.get("blocked_reason"):
            raise Hold("peer_active_at_start", "cancelled")
        action, baseline = reconcile_peer_codex_session_with_baseline(
            lambda: peer, current, captured, canonical_only=True, created_on_peer=recovery.created_on_peer(current),
            origin_verified_self=recovery.created_on_self(current),
        )
        if action != "match":
            if action in ("superseded", "peer_session_replaced") or action.startswith("original_"):
                raise Hold(action, "cancelled")
            raise Hold(action)
        job["peer"] = baseline
        original = recovery._session_with_turn(replace(current, title="", project_name=""), turn)
        if not original.scope or recovery.binding.instance_status() != "verified":
            raise Hold("meter_binding_unverified")
        decision = adapter.validate_resume(original)
        if decision.status != "ready":
            raise Hold(decision.reason)
        if "session" in job:
            old = session_from_record(job["session"])
            if any(getattr(old, k) != getattr(original, k) for k in COMPATIBLE_SETTINGS):
                raise Hold("baseline_changed", "cancelled")
        job["session"] = asdict(original)
        return original

    def _conflicts(self, job, snapshot=None):
        now = self.clock()
        for store in self.stores.values():
            state = store.read()
            for task in state["tasks"].values():
                session = task["session"]
                if session["provider"] != "codex":
                    continue
                if (session["provider_id"] == job["registration"]["thread"]
                        and task["status"] in ("waiting_quota", "ready", "accepted", "dispatching")):
                    raise Hold("quota_recovery_pending")
                if session["scope"] == job["session"]["scope"] and not task.get("simulation"):
                    self._cooldown((task.get("dispatch") or {}).get("claimed_at"), now, snapshot)
            last = state.get("wake_last_dispatch")
            if last and last["scope"] == job["session"]["scope"]:
                self._cooldown(last["at"], now, snapshot)

    def _cooldown(self, sent, now, snapshot):
        if sent and (now - sent < self.config.launch_interval or snapshot and snapshot.observed_at <= sent):
            raise Hold("quota_recheck_after_send")

    def _claim(self, job, snapshot, original):
        # Called by send_resume on its dedicated socket, immediately before ws.send.
        # Fetch fresh inputs outside the quota lock. Fence the reads with the
        # exact durable run and revalidate all decisions in one short claim.
        reg = job["registration"]
        before = self._locate(job)
        start = time.monotonic()
        view = self._status(reg)
        current = self._session(job)
        recovery, adapter, peer = self._clients(job["entry"])
        peer_app = job["peer"].get("app_id")
        peer_idle = not peer_app or peer.idle_without_approvals(peer_app)
        idle = recovery.client.idle_without_approvals(job["app"])
        with self.scheduler._cross_store_lock():
            if identity(reg["root"], view) != reg or not ready(view):
                raise Hold("research_not_ready")
            if before != self._locate(job) or time.monotonic() - start > self.config.cloudcli_timeout:
                raise Hold("preflight_stale")
            if not idle or not peer_idle:
                raise Hold("approval_or_activity_pending")
            self._conflicts(job, snapshot)
            decision = adapter.quota_readiness(snapshot, current, self.clock())
            if decision.status != "ready":
                raise Hold(decision.reason)
            if current != original or self.stop.is_set():
                raise Hold("preflight_changed")
            if self.preview:
                return False
            with self.store.edit() as state:
                jobs = state["wakes"]
                rid = reg["request_id"]
                if jobs[rid]["status"] != "ready" or jobs[rid]["registration"] != reg:
                    raise Hold("claim_superseded")
                job.update(status="intent", reason="awaiting_native_turn", sent_at=self.clock())
                jobs[rid] = job
                state["wake_last_dispatch"] = dict(at=job["sent_at"], scope=job["session"]["scope"])
            return True

    def _confirm(self, job):
        if (job["entry"] not in self.config.wake_entries
                or job["registration"]["root"] not in self.config.wake_roots):
            return
        recovery = self._clients(job["entry"])[0]
        outcome = recovery.confirm(session_from_record(job["session"]), job["sent_at"], message(job["registration"]))
        if type(outcome) in (int, float):
            job["confirmed_at"] = outcome
            self._save(job, "confirmed", "native_run_confirmed")
        elif outcome or self.clock() - job["sent_at"] >= self.config.confirmation_timeout:
            self._save(job, "unknown", outcome or "receipt_unverified")

    def _process(self, job, view):
        try:
            if job.get("status") in SENT:
                self._confirm(job)
                return
            reg = job["registration"]
            if view is None:
                view = self._status(reg)
            if identity(reg["root"], view) != reg:
                raise Hold("registration_changed")
            complete = ready(view)
            original = self._session(job)
            if not complete:
                code = view["reason"]["code"]
                if isinstance(code, str) and code.startswith("TARGET_"):
                    raise Hold("research_manual_required", "cancelled")
                raise Hold("research_waiting" if code == "WAITING" else "research_not_ready")
            self._conflicts(job)
            recovery, adapter, _ = self._clients(job["entry"])
            snapshot = adapter.read_quota(original.scope)
            decision = adapter.quota_readiness(snapshot, original, self.clock())
            if decision.status != "ready":
                raise Hold(decision.reason)
            self._save(job, "ready", "research_ready")
            if self.preview:
                issue = recovery.client.resume_catalog_issue(original)
                if issue:
                    raise Hold(issue.reason)
                self._claim(job, snapshot, original)
                self._save(job, "ready", self.mode)
                return
            receipt = recovery.client.send_resume(
                original, message(reg), verify_turn=lambda session: self._claim(job, snapshot, session),
            )
            if "sent_at" not in job:
                changed = receipt.status == "conflict" or receipt.reason == "cloudcli_resume_target_changed"
                raise Hold(receipt.reason, "cancelled" if changed else "waiting")
            if receipt.status in ("conflict", "rejected"):
                self._save(job, "unknown", receipt.reason)
            else:
                self._confirm(job)
        except Hold as exc:
            if "sent_at" not in job:
                self._save(job, exc.status, exc.reason)
        except Exception:
            if "sent_at" in job:
                self._save(job, "unknown", "reconcile_unavailable")
            else:
                self._save(job, "waiting", "read_unavailable")

    def run(self):
        try:
            jobs = self.store.read().get("wakes", {})
            for job in jobs.values():
                if job["status"] in SENT and not self.stop.is_set():
                    self._process(job, None)
            for root in self.config.wake_roots:
                if self.stop.is_set():
                    break
                active = {rid: j for rid, j in jobs.items() if j["registration"]["root"] == root}
                exclude = [rid for rid, j in active.items() if j["status"] in DONE | SENT]
                try:
                    data = read_control(root, "external-colab-wake-pending",
                                        *(arg for rid in exclude[-1000:] for arg in ("--exclude-request-id", rid)))
                    self.report["roots"][root] = "partial" if data["unavailable_projects"] else "ok"
                    views = {}
                    for view in data["requests"]:
                        try:
                            reg = identity(root, view)
                        except Exception as exc:
                            self.report["roots"][root] = exc.reason if isinstance(exc, Hold) else "invalid_registration"
                            continue
                        rid = reg["request_id"]
                        if rid in jobs and jobs[rid]["registration"] != reg:
                            self.report["roots"][root] = "identity_conflict"
                            continue
                        views[rid] = view
                        active.setdefault(rid, dict(registration=reg, status="waiting"))
                except Exception:
                    self.report["roots"][root] = "read_unavailable"
                    continue
                for rid, job in active.items():
                    if self.stop.is_set():
                        break
                    if job["status"] not in DONE | SENT:
                        self._process(job, views.get(rid))
            with self.store.edit() as state:
                state["wake_poll"] = self.report
        except Exception:
            # Isolate unavailable control/state files from quota scheduling and notices.
            return
        finally:
            for recovery, _ in (self.connections or {}).values():
                recovery.client.close()
