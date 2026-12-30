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
    fork_client, fork_store, reconcile_peer_codex_session_with_baseline,
)
from .auth import user_credential
from .cloudcli import CloudCLIClient
from .notify import NoticeDeliveryUnknown, send_wechat
from .providers import antigravity as agy
from .providers.antigravity import ForkRuntime
from .providers.codex import CodexAdapter
from .providers.recovery import CodexRecovery
from .providers.rollout import FORK_CODEX_ORIGIN, OFFICIAL_CODEX_ORIGIN
from .scheduler import COMPATIBLE_SETTINGS, Scheduler, resume_message, session_from_record

CONTROL = Path("/home/research/workspace/projects/AutoResearch/bin/researchctl")
OFFICIAL, FORK = "production_codex", "fork_codex"
AGY = "fork_antigravity"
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
    provider = origin.get("provider")
    thread, turn = origin["native_thread_id"], origin["turn_id"]
    if str(UUID(thread)) != thread or UUID(thread).int == 0:
        raise Hold("native_origin_unverified")
    if provider == "antigravity":
        if (origin["source"] != "ANTIGRAVITY_SOURCE_METADATA+transcript"
                or not re.fullmatch(rf"agy:{thread}:(0|[1-9][0-9]*)", turn)):
            raise Hold("antigravity_native_origin_unverified")
    elif (provider != "codex" or origin["source"] != "CODEX_THREAD_ID+rollout"
          or UUID(thread).version != 7 or str(UUID(turn)) != turn or UUID(turn).int == 0):
        raise Hold("native_origin_unverified")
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
            or origin["verification"] != "SIDECAR_REQUIRED"
            or any(origin[k] is not None for k in ("entry", "web_project_id", "web_session_id", "run_id"))):
        raise Hold("registration_unverified")
    registered = datetime.fromisoformat(view["registered_at"])
    if not registered.tzinfo:
        raise Hold("native_origin_unverified")
    return dict(root=root, thread=thread, turn=turn, registered=registered.timestamp(),
                **({"provider": provider} if provider == "antigravity" else {}),
                **{k: view[k] for k in ("request_id", "project_id", "target_kind", "target_id",
                                        "created_event_id", "created_seq", "registered_seq", "launch")})


def ready(view):
    if view["request_status"] in ("SUPERSEDED", "INVALIDATED", "CANCELLED"):
        raise Hold("research_" + view["request_status"].lower(), "cancelled")
    if view["request_status"] != "REGISTERED":
        raise Hold("registration_unverified")
    return (view["ready"] is True and view["target_status"] == "COMPLETE"
            and view["reason"]["code"] == "RESEARCH_READY")


def message(reg, *, isolated=False):
    body = _body(reg, isolated)
    if reg.get("provider") == "antigravity":
        return resume_message(body, reg["request_id"].removeprefix("wake-"))
    return body


def _body(reg, isolated):
    if isolated:
        return ("AutoResearch Colab 隔离 TEST，仅验证原会话接续。请只回复 WAKE_TEST_OK，"
                f"不要使用任何工具或输出任务状态标记。\nrequest_id={reg['request_id']}")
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
    # Only the rollout directory is needed. No subscription binding, no quota probe.
    auth = Path(config.codex_auth_file).expanduser()
    return {
        entry: (CodexRecovery(client, auth, None, allowed_origins=(origin,)), CodexAdapter())
        for entry, client, origin in (
            (OFFICIAL, official, OFFICIAL_CODEX_ORIGIN),
            (FORK, fork, FORK_CODEX_ORIGIN),
        )
    }


class WakePoll:
    def __init__(self, config, store, mode, stop, *, clock=time.time):
        self.config, self.store, self.mode, self.stop = config, store, mode, stop
        self.clock = clock
        self.stores = {OFFICIAL: store, FORK: fork_store(store)}
        self.scheduler = Scheduler(store, config, {}, None, peer_store=self.stores[FORK])
        self.connections = None
        self.agy_client = None
        self.runtime = ForkRuntime()
        self.preview = mode in ("observe", "dry-run")
        self.report = {"mode": mode, "entries": config.wake_entries, "roots": {}, "preview": {}}

    def _antigravity(self):
        if not self.config.antigravity_enabled:
            raise Hold("fork_disabled")
        if not self.agy_client:
            self.agy_client = fork_client(
                self.config, authenticated=True,
                exclude_session=lambda app: self.runtime.is_orchestrated_worker(app, on_unknown=True),
            )
        return self.agy_client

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
        provider = reg.get("provider", "codex")
        stores = {AGY: self.stores[FORK]} if provider == "antigravity" else self.stores
        for entry, store in stores.items():
            runs = store.read().get("wake_runs", {})
            if entry == job.get("entry") and job["app"] in runs:
                if runs[job["app"]]["run_id"] != job["run_id"]:
                    raise Hold("web_run_replaced", "cancelled")
            for app, row in runs.items():
                if row.get("provider", "codex") != provider or row["provider_id"] != reg["thread"]:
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

    def _agy_session(self, job, row):
        if row["kind"] != "completed":
            raise Hold("waiting_for_turn_end")
        client = self._antigravity()
        if client.is_orchestrated_worker(job["app"]):
            raise Hold("worker_or_identity_unverified")
        current = agy.resume_target(client, self.runtime, job["app"], research_wake=True)
        if current is None:
            raise Hold("antigravity_session_unavailable")
        if current.archived or any(getattr(current, k) != row[k] for k in (
            "project_id", "project_path", "provider_id"
        )):
            raise Hold("web_session_changed", "cancelled")
        reg = job["registration"]
        if current.latest_turn_id and current.latest_turn_id != reg["turn"]:
            # The summary can still point at the preceding input just after completion.
            if int(current.latest_turn_id.rsplit(":", 1)[1]) < int(reg["turn"].rsplit(":", 1)[1]):
                raise Hold("waiting_for_native_summary")
            raise Hold("newer_native_turn", "cancelled")
        if current.running or current.settings_reason == "antigravity_native_session_killed":
            raise Hold("web_session_active_or_killed", "cancelled")
        if not current.settings_verified:
            reason = current.settings_reason or "antigravity_settings_unverified"
            changed = reason.endswith("_mismatch") or reason in {
                "antigravity_bypass_provenance_unverified", "antigravity_native_turn_failed", "newer_native_turn",
            }
            raise Hold(reason, "cancelled" if changed else "waiting")
        if current.running is not False or current.background_active is not False or current.archived is not False:
            raise Hold("web_idle_unverified")
        user_time = current.effective_options["native_user_time"]
        if user_time is None or not row["started"] - 1 <= user_time <= reg["registered"]:
            raise Hold("run_time_mismatch")
        return replace(current, title="", project_name="")

    def _session(self, job):
        row = self._locate(job)
        original = self._agy_session(job, row) if job["entry"] == AGY else self._codex_session(job, row)
        if "session" in job:
            old = replace(session_from_record(job["session"]), scope=None)
            if any(getattr(old, k) != getattr(original, k) for k in COMPATIBLE_SETTINGS):
                raise Hold("baseline_changed", "cancelled")
        job["session"] = asdict(original)
        return original

    def _codex_session(self, job, row):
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
        supplement = job["entry"] == OFFICIAL and row["kind"] == "turn_complete"
        if turn.status != "completed" or not (row["kind"] == "completed" or supplement):
            raise Hold("waiting_for_turn_end")
        turn = recovery.rollout.terminal_for_run(current, row["started"], row["ended"])
        if (not turn or turn.turn_id != reg["turn"] or turn.status != "completed"
                or turn.finished_at < reg["registered"] or (supplement and not turn.work_started)):
            raise Hold("native_terminal_unverified")
        if current.running or current.background_active:
            raise Hold("web_session_active", "cancelled")
        if current.running is not False or current.background_active is not False or current.archived is not False:
            raise Hold("web_idle_unverified")
        if recovery.rollout.thread_origin(current) not in (OFFICIAL_CODEX_ORIGIN, FORK_CODEX_ORIGIN):
            raise Hold("native_origin_unverified")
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
        original = recovery.turn_settings(replace(current, title="", project_name=""), turn)
        decision = adapter.validate_resume(original)
        if decision.status != "ready":
            raise Hold(decision.reason)
        return original

    def _conflicts(self, job):
        reg = job["registration"]
        for store in self.stores.values():
            state = store.read()
            for task in state["tasks"].values():
                session = task["session"]
                if (session["provider"] == reg.get("provider", "codex") and session["provider_id"] == reg["thread"]
                        and task["status"] in ("waiting_quota", "ready", "accepted", "dispatching")):
                    raise Hold("quota_recovery_pending")
            for prior in state.get("wakes", {}).values():
                previous = prior["registration"]
                if (prior["status"] in SENT | {"confirmed"} and previous["thread"] == reg["thread"]
                        and previous["turn"] == reg["turn"]):
                    raise Hold("turn_already_dispatched", "cancelled")

    def _claim(self, job, original):
        # Called by send_resume on its dedicated socket, immediately before ws.send.
        # Fetch fresh inputs outside the quota lock. Fence the reads with the
        # exact durable run and revalidate all decisions in one short claim.
        reg = job["registration"]
        before = self._locate(job)
        start = time.monotonic()
        view = self._status(reg)
        current = self._session(job)
        if job["entry"] == AGY:
            client, peer_idle = self._antigravity(), True
        else:
            recovery, _, peer = self._clients(job["entry"])
            client = recovery.client
            peer_app = job["peer"].get("app_id")
            peer_idle = not peer_app or peer.idle_without_approvals(peer_app)
        idle = client.idle_without_approvals(job["app"])
        with self.scheduler._cross_store_lock():
            if identity(reg["root"], view) != reg or not ready(view):
                raise Hold("research_not_ready")
            if before != self._locate(job) or time.monotonic() - start > self.config.cloudcli_timeout:
                raise Hold("preflight_stale")
            if not idle or not peer_idle:
                raise Hold("approval_or_activity_pending")
            self._conflicts(job)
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
                job["isolated"] = self.mode == "resume"
                job["notify"] = self.mode == "auto" and self.config.wechat_enabled
                jobs[rid] = job
            return True

    def _confirm(self, job):
        if (job["entry"] not in self.config.wake_entries
                or job["registration"]["root"] not in self.config.wake_roots):
            return
        original = session_from_record(job["session"])
        body = message(job["registration"], isolated=job.get("isolated", False))
        if job["entry"] == AGY:
            outcome = agy.confirm_resume(self._antigravity(), self.runtime, original, job["sent_at"], body)
        else:
            outcome = self._clients(job["entry"])[0].confirm_wake(original, job["sent_at"], body)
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
            self._save(job, "ready", "research_ready")
            body = message(reg, isolated=self.mode == "resume")
            if job["entry"] == AGY:
                client = self._antigravity()
                facts = self.runtime.inspect(client)
                if self.preview:
                    if (facts["status"] != "verified" or not facts.get("strict_resume")
                            or (original.permission_mode == "bypassPermissions"
                                and not facts.get("strict_unrestricted_resume"))
                            or not agy.supported_model(client, original)):
                        raise Hold("antigravity_strict_resume_unavailable")
                else:
                    receipt = agy.send_resume(
                        client, self.runtime, client, facts, original, body, self.config.cloudcli_timeout,
                        verify_wake=lambda session: self._claim(job, session),
                    )
            else:
                client = self._clients(job["entry"])[0].client
                if self.preview:
                    issue = client.resume_catalog_issue(original)
                    if issue:
                        raise Hold(issue.reason)
                else:
                    receipt = client.send_resume(original, body, verify_turn=lambda session: self._claim(job, session))
            if self.preview:
                self._claim(job, original)
                self._save(job, "ready", self.mode)
                return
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

    def _notify_results(self):
        """Claim each wake outcome once, independently of quota notices and chat delivery."""
        if self.mode != "auto" or not self.config.wechat_enabled:
            return
        for rid, job in self.store.read().get("wakes", {}).items():
            reg = job["registration"]
            status = job["status"]
            if (not job.get("notify") or status not in ("confirmed", "unknown")
                    or job.get("entry") not in self.config.wake_entries
                    or reg["root"] not in self.config.wake_roots
                    or status in job.get("notices", {})
                    or (status == "unknown" and self.clock() - job["sent_at"] < self.config.confirmation_timeout)):
                continue
            with self.store.edit() as state:
                saved = state["wakes"][rid]
                notices = saved.setdefault("notices", {})
                if saved["status"] != status or status in notices:
                    continue
                notices[status] = "unconfirmed"
            port = "3001" if job["entry"] == OFFICIAL else "3102"
            provider = "Antigravity" if job["entry"] == AGY else "Codex"
            kind = "任务" if reg["target_kind"] == "task" else "实验组"
            result = ("已确认原科研对话开始接续。" if status == "confirmed"
                      else "未确认原科研对话开始接续。请检查原会话，侧车不会重发。")
            content = (f"课题 {reg['project_id']} 的 Colab {kind} {reg['target_id']} 已完成。\n"
                       f"CloudCLI {port} {provider} · {result}\n请求 {rid}")
            try:
                delivered = send_wechat("AutoResearch 科研接续", content)
            except NoticeDeliveryUnknown:
                continue
            with self.store.edit() as state:
                state["wakes"][rid]["notices"][status] = "sent" if delivered else "disabled"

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
            self._notify_results()
        except Exception:
            # Isolate unavailable control/state files from quota scheduling and notices.
            return
        finally:
            if self.agy_client:
                self.agy_client.close()
            for recovery, _ in (self.connections or {}).values():
                recovery.client.close()
