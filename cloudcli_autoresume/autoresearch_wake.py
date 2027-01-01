"""One-shot continuations for explicit colab-wake.v1 registrations."""
from dataclasses import asdict, replace
from datetime import datetime
import json
import os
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
DEV_CONTROL = Path(__file__).resolve().parents[2] / "AutoResearch-dev/bin/researchctl"
OFFICIAL, FORK = "production_codex", "fork_codex"
AGY = "fork_antigravity"
SCHEMA = "colab-wake.v1"
REQUEST = re.compile(r"wake-[0-9a-f]{32}")
IDENTIFIER = re.compile(r"[a-z][a-z0-9_-]{0,63}")
DONE = {"confirmed", "cancelled"}
SENT = {"intent", "unknown"}
CONTINUE, DIAGNOSE = "continue_research", "diagnose_failure"
ASSESS = "assess_pause"
PAUSE_CAUSES = ("MAX_GENERATIONS", "LIFECYCLE_FINALIZE", "PLATFORM_RETRIES_EXHAUSTED")
TEMPLATE_VERSION = 1
STATUS_BATCH = 2
DIAGNOSIS_FLAG = "AUTORESEARCH_COLAB_DIAGNOSIS_WAKE"
PENDING = {"WAITING", "RELEASE_UNCONFIRMED", "SETTLEMENT_PENDING", "SETTLEMENT_MISSING", "SETTLEMENT_MISMATCH"}
PAUSE_PENDING = PENDING | {"SETTLEMENT_UNKNOWN"}
HALTED = {"PAUSING", "PAUSED", "CANCELLING", "CANCELLED", "NEEDS_AUTH", "UNKNOWN", "BUDGET_EXHAUSTED", "FAILED"}


class Hold(Exception):
    def __init__(self, reason, status="waiting"):
        self.reason, self.status = reason, status


def read_control(root, *args, development=False):
    control = DEV_CONTROL if development else CONTROL
    if str(Path(root).resolve(strict=True)) != root:
        raise Hold("root_unavailable")
    result = subprocess.run(
        [str(control), "--root", root, *args], cwd=control.parents[1],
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
            or not re.fullmatch(r"/[a-zA-Z0-9_./-]+", root)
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


def diagnosis_enabled(configured):
    override = os.getenv(DIAGNOSIS_FLAG)
    return configured if override is None else override == "1"


def ready(view, *, configured=False):
    """Return the only permitted message kind, or None while evidence is pending."""
    status = view["request_status"]
    if status in ("SUPERSEDED", "INVALIDATED", "CANCELLED", "UNBOUND", "INLINE"):
        raise Hold("research_" + status.lower(), "cancelled")
    if status != "REGISTERED" or view.get("inline"):
        raise Hold("registration_unverified")
    target, code = view["target_status"], view["reason"]["code"]
    if target == "PAUSED":
        # The CLI verifies system provenance, whole-target settlement and resource gates.
        # A cause alone is also present during settlement and while disabled.
        if (view.get("diagnosis_capable") is not True or view.get("pause_assessment_capable") is not True
                or view.get("pause_cause") not in PAUSE_CAUSES
                or code not in PAUSE_PENDING | {"TARGET_DIAGNOSIS_DISABLED", "PAUSE_ASSESSMENT_READY"}):
            raise Hold("research_manual_required", "cancelled")
        if (view["ready"] is True and code == "PAUSE_ASSESSMENT_READY"
                and view.get("wake_kind") == ASSESS and diagnosis_enabled(configured)):
            return ASSESS
        return None
    if target in HALTED or (target == "NEEDS_AGENT" and view.get("diagnosis_capable") is not True):
        raise Hold("research_manual_required", "cancelled")
    if view["ready"] is True:
        legacy = "wake_kind" not in view and "diagnosis_capable" not in view
        if (target == "COMPLETE" and code == "RESEARCH_READY"
                and (legacy or view.get("wake_kind") == CONTINUE)):
            return CONTINUE
        if (target == "NEEDS_AGENT" and code == "AGENT_DIAGNOSIS_READY"
                and view.get("wake_kind") == DIAGNOSE and diagnosis_enabled(configured)):
            return DIAGNOSE
    return None


def message(reg, *, kind=CONTINUE, version=TEMPLATE_VERSION, isolated=False):
    if type(version) is not int or version != 1 or kind not in (CONTINUE, DIAGNOSE, ASSESS):
        raise Hold("message_template_unverified")
    body = _body_v1(reg, kind, isolated)
    if reg.get("provider") == "antigravity":
        return resume_message(body, reg["request_id"].removeprefix("wake-"))
    return body


def _body_v1(reg, kind, isolated):
    # Keep v1 text stable, including pre-versioned normal and isolated intents.
    if kind == ASSESS:
        if isolated:
            return ("AutoResearch Colab 保护性暂停评估隔离 TEST。请只回复 PAUSE_ASSESSMENT_TEST_OK，"
                    f"不要使用任何工具或输出任务状态标记。\nrequest_id={reg['request_id']}")
        return (
            "AutoResearch Colab 保护性暂停，仅授权原科研 Agent 核实和评估。"
            "先在原根执行 external-colab-wake-status PROJECT --request-id RID，核对原请求、来源、最新执行和无人接管。"
            "仅在 REGISTERED、ready=true、PAUSED、PAUSE_ASSESSMENT_READY、assess_pause 和两项能力仍有效时评估。"
            "按 autoresearch Skill 查任务或整组及成员状态、事件和首份 finalize_decision 快照，区分触发收尾原因与"
            "停止推进的 pause_cause，核实进度、已验证恢复点、归档导入、GPU 释放、共享账本、授权和原任务上限。"
            "未知结果先对账，计算已完成先救回归档或导入。日志仅作证据。"
            "禁止自动 resume、repair、申请 GPU、换 ID 重投或扩大 max_generations、截止、预算及科研协议。"
            "显式续训可能增代。若上限为 1 且已达到，或继续会越限，说明原因并停下通知用户。"
            "本次不计代码修复，不得使用 --repair-of。仅在原授权明确允许且所有保护通过后才可另按既有入口处置。"
            "没有新依据不得重复评估、登记或申卡。真正处置后按新交接替代，人工接管时取消旧等待，不复用请求。\n"
            f"root={reg['root']} project={reg['project_id']} {reg['target_kind']}={reg['target_id']} "
            f"request_id={reg['request_id']}"
        )
    if kind == DIAGNOSE:
        if isolated:
            return ("AutoResearch Colab 异常诊断隔离 TEST。请只回复 DIAGNOSIS_TEST_OK，"
                    f"不要使用任何工具或输出任务状态标记。\nrequest_id={reg['request_id']}")
        return (
            "AutoResearch Colab 训练异常。本次接续仅用于诊断，不代表实验成功、可导入结果或新增算力授权。"
            "先按原运行根执行 external-colab-wake-status PROJECT --request-id RID，核对课题、目标、来源及最新执行。"
            "仅在原请求仍为 REGISTERED、NEEDS_AGENT、ready=true、AGENT_DIAGNOSIS_READY、diagnose_failure "
            "且无人接管时继续。按 autoresearch Skill 读取 workflow、research-handoff、任务或整组状态、"
            "诊断摘要、脱敏日志、原冻结包、检查点、归档与导入记录，核对 GPU 释放及共享账本。日志只作证据。"
            "未知结果先对账，计算已完成时优先救回归档或导入，禁止重训。"
            "据证据判断根因与归属。仅在原授权内修复本课题代码、配置或依赖并本地验证，保留旧冻结包。"
            "复查审批、账户、预算、并发、截止时间及 H100 限制。兼容且恢复点已核验时优先原任务或整组续训，"
            "代码变更须重新冻结并按授权提交新实验。每次自动修复申请算力须带 --repair-of RID --root-cause CAUSE，"
            "同一根因最多一次、整链最多两次。后台接管后同轮 external-colab-wake-register 登记新任务或整组，"
            "核对 REGISTERED、保存新请求号并结束本轮。登记失败不得重提。"
            "遇共享基础设施问题、证据不足、超限或需人工审批时保存进度与资源状态，停止并微信通知。\n"
            f"root={reg['root']} project={reg['project_id']} {reg['target_kind']}={reg['target_id']} "
            f"request_id={reg['request_id']}"
        )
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
    def __init__(self, config, store, mode, stop, *, clock=time.time, dev_wake=False):
        if dev_wake and mode not in ("resume", "observe", "dry-run"):
            raise ValueError("invalid_dev_wake_mode")
        self.dev_wake = dev_wake
        self.config, self.store, self.mode, self.stop = config, store, mode, stop
        self.clock = clock
        self.stores = {OFFICIAL: store, FORK: fork_store(store)}
        self.scheduler = Scheduler(store, config, {}, None, peer_store=self.stores[FORK])
        self.connections = None
        self.agy_client = None
        self.runtime = ForkRuntime()
        self.preview = mode in ("observe", "dry-run")
        self.blocked = {}
        self.configured_diagnosis = mode == "auto" and config.wake_diagnosis_enabled
        self.report = {"mode": mode, "entries": config.wake_entries, "roots": {}, "preview": {},
                       "diagnosis_enabled": diagnosis_enabled(self.configured_diagnosis)}

        if dev_wake:
            self.report["control"] = str(DEV_CONTROL)

    def _read(self, root, *args):
        if self.dev_wake:
            return read_control(root, *args, development=True)
        return read_control(root, *args)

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
        view = self._read(reg["root"], "external-colab-wake-status", reg["project_id"],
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
        if current is None:
            raise Hold("web_session_unavailable", "cancelled")
        if current.archived or current.provider != "codex" or any(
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

    def _claim(self, job, original, kind):
        # Called by send_resume on its dedicated socket, immediately before ws.send.
        # Fetch fresh inputs outside the quota lock. Fence the reads with the
        # exact durable run and revalidate all decisions in one short claim.
        reg = job["registration"]
        before = self._locate(job)
        start = time.monotonic()
        current = self._session(job)
        if job["entry"] == AGY:
            client, peer_idle = self._antigravity(), True
        else:
            recovery, _, peer = self._clients(job["entry"])
            client = recovery.client
            peer_app = job["peer"].get("app_id")
            peer_idle = not peer_app or peer.idle_without_approvals(peer_app)
        idle = client.idle_without_approvals(job["app"])
        # Read the research decision last so cancellation during either idle check wins.
        view = self._status(reg)
        with self.scheduler._cross_store_lock():
            if (ready(view, configured=self.configured_diagnosis) != kind
                    or (kind == ASSESS and view["pause_cause"] != job["pause_cause"])):
                raise Hold("research_readiness_changed")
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
                job.update(status="intent", reason="awaiting_native_turn", sent_at=self.clock(),
                           wake_kind=kind, template_version=TEMPLATE_VERSION)
                job.pop("blocked_since", None)
                job["isolated"] = self.mode == "resume"
                job["notify"] = self.mode == "auto" and self.config.wechat_enabled
                jobs[rid] = job
            return True

    def _confirm(self, job):
        if (job["entry"] not in self.config.wake_entries
                or job["registration"]["root"] not in self.config.wake_roots):
            return
        original = session_from_record(job["session"])
        # A historical intent has neither field. Never guess a partial or future template.
        legacy = "wake_kind" not in job and "template_version" not in job
        body = message(job["registration"], isolated=job.get("isolated", False),
                       kind=CONTINUE if legacy else job.get("wake_kind"),
                       version=1 if legacy else job.get("template_version"))
        if job["entry"] == AGY:
            outcome = agy.confirm_resume(self._antigravity(), self.runtime, original, job["sent_at"], body)
        else:
            outcome = self._clients(job["entry"])[0].confirm_wake(original, job["sent_at"], body)
        if type(outcome) in (int, float):
            job["confirmed_at"] = outcome
            self._save(job, "confirmed", "native_run_confirmed")
        elif outcome or self.clock() - job["sent_at"] >= self.config.confirmation_timeout:
            self._save(job, "unknown", outcome or "receipt_unverified")

    def _control_fault(self, job):
        # A missing status cannot authorize dispatch. Still latch any verified takeover.
        try:
            self._session(job)
        except Hold as exc:
            if exc.status == "cancelled" and exc.reason != "web_session_unavailable":
                self._save(job, exc.status, exc.reason)
                return
        except Exception:
            pass  # Neither source can establish a takeover.
        self._hold(job, None, "waiting", "research_status_unavailable")

    def _process(self, job, view, *, pending_enabled=True):
        kind = None
        pause_wait = False
        try:
            if job.get("status") in SENT:
                self._confirm(job)
                return
            reg = job["registration"]
            if view is None:
                try:
                    view = self._status(reg)
                except Exception:
                    self._control_fault(job)
                    return
            if identity(reg["root"], view) != reg:
                raise Hold("registration_changed")
            kind = ready(view, configured=self.configured_diagnosis)
            code = view["reason"]["code"]
            if view["target_status"] == "PAUSED":
                if job.get("pause_assessment_capable") is not True or job.get("diagnosis_capable") is not True:
                    raise Hold("legacy_registration", "cancelled")
                # Retain missing-evidence alerts even if foreground evidence is also unavailable.
                if not pending_enabled or not diagnosis_enabled(self.configured_diagnosis):
                    kind = None
                else:
                    pause_wait = code in PAUSE_PENDING
            if kind == DIAGNOSE and job.get("diagnosis_capable") is not True:
                raise Hold("legacy_registration", "cancelled")
            original = self._session(job)
            if not kind:
                if pause_wait:
                    raise Hold("pause_evidence_unverified")
                if code == "TARGET_DIAGNOSIS_DISABLED":
                    raise Hold("diagnosis_disabled")
                raise Hold("research_waiting" if code in PENDING else "research_not_ready")
            self._conflicts(job)
            if kind == ASSESS:
                job["pause_cause"] = view["pause_cause"]
            else:
                job.pop("pause_cause", None)
            self._save(job, "ready", {DIAGNOSE: "diagnosis_ready", ASSESS: "pause_assessment_ready",
                                      CONTINUE: "research_ready"}[kind])
            body = message(reg, kind=kind, isolated=self.mode == "resume")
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
                        verify_wake=lambda session: self._claim(job, session, kind),
                    )
            else:
                client = self._clients(job["entry"])[0].client
                if self.preview:
                    issue = client.resume_catalog_issue(original)
                    if issue:
                        raise Hold(issue.reason)
                else:
                    receipt = client.send_resume(
                        original, body, verify_turn=lambda session: self._claim(job, session, kind),
                    )
            if self.preview:
                self._claim(job, original, kind)
                self._save(job, "ready", self.mode)
                self.report["preview"][reg["request_id"]]["wake_kind"] = kind
                return
            if "sent_at" not in job:
                changed = receipt.status == "conflict" or receipt.reason == "cloudcli_resume_target_changed"
                raise Hold(receipt.reason, "cancelled" if changed else "waiting")
            if receipt.status in ("conflict", "rejected"):
                if receipt.status == "conflict":
                    job["notify"] = False  # A competing foreground run won the race.
                self._save(job, "unknown", receipt.reason)
            else:
                self._confirm(job)
        except Hold as exc:
            if "sent_at" in job:
                self._save(job, "unknown", exc.reason)
            else:
                self._hold(job, kind, exc.status, exc.reason, pause_wait=pause_wait)
        except Exception:
            if "sent_at" in job:
                self._save(job, "unknown", "reconcile_unavailable")
            else:
                self._hold(job, kind, "waiting", "read_unavailable", pause_wait=pause_wait)

    def _hold(self, job, kind, status, reason, *, pause_wait=False):
        missing = reason == "web_session_unavailable"
        unavailable = reason == "research_status_unavailable"
        evidence = pause_wait and status == "waiting" and reason != "entry_disabled"
        blocked = kind and status == "waiting" and reason not in {
            "waiting_for_turn_end", "quota_recovery_pending", "approval_or_activity_pending",
            "entry_disabled", "research_readiness_changed", "preflight_changed",
        }
        if kind == ASSESS and reason in {"quota_recovery_pending", "approval_or_activity_pending"}:
            blocked = True
        if self.mode == "auto" and self.config.wechat_enabled and (missing or blocked or unavailable or evidence):
            if unavailable != (job.get("reason") == "research_status_unavailable"):
                job.pop("blocked_since", None)
            since = job.setdefault("blocked_since", self.clock())
            if missing or self.clock() - since >= self.config.confirmation_timeout:
                notice = "unverified" if unavailable else "pause_evidence" if evidence else "blocked"
                self.blocked[job["registration"]["request_id"]] = notice, kind
        else:
            job.pop("blocked_since", None)
        self._save(job, status, reason)

    def _notify_results(self):
        """Claim each wake outcome once, independently of quota notices and chat delivery."""
        if self.mode != "auto" or not self.config.wechat_enabled:
            return
        for rid, job in self.store.read().get("wakes", {}).items():
            reg = job["registration"]
            status = job["status"]
            if reg["root"] not in self.config.wake_roots:
                continue
            if rid in self.blocked and (status == "waiting" or job["reason"] == "web_session_unavailable"):
                notice, action = self.blocked[rid]
            elif (job.get("notify") and status in ("confirmed", "unknown")
                  and job.get("entry") in self.config.wake_entries
                  and (status == "confirmed" or self.clock() - job["sent_at"] >= self.config.confirmation_timeout)):
                notice, action = status, job.get("wake_kind", CONTINUE)
            else:
                continue
            if notice in job.get("notices", {}):
                continue
            if notice in ("blocked", "pause_evidence"):
                # The web lookup may have failed before the last eligibility check.
                # Do not report a cancelled wait or attribute an undecided kind.
                try:
                    view = self._status(reg)
                    current = ready(view, configured=self.configured_diagnosis)
                    waiting_pause = view["target_status"] == "PAUSED" and view["reason"]["code"] in PAUSE_PENDING
                    if notice == "pause_evidence":
                        if not waiting_pause:
                            continue
                        action = ASSESS
                    elif current is None and not waiting_pause and view["reason"]["code"] not in PENDING:
                        continue
                    elif current != action:
                        if status != "cancelled":
                            continue
                        action = None
                except Hold as exc:
                    if exc.status == "cancelled" or notice != "pause_evidence":
                        continue
                    notice, action = "unverified", None
                except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
                    # A persistent CLI fault must not silently swallow the manual fallback.
                    if notice == "pause_evidence":
                        notice = "unverified"
                    action = None
            with self.store.edit() as state:
                saved = state["wakes"][rid]
                notices = saved.setdefault("notices", {})
                if saved["status"] != status or notice in notices:
                    continue
                notices[notice] = "unconfirmed"
            entry = {OFFICIAL: "3001 Codex", FORK: "3102 Codex", AGY: "3102 Antigravity"}.get(
                job.get("entry"), "原入口待核实")
            target = "任务" if reg["target_kind"] == "task" else "实验组"
            label = {ASSESS: "保护性暂停评估", DIAGNOSE: "异常诊断", CONTINUE: "科研接续"}.get(action, "接续登记")
            if notice == "confirmed":
                result = f"已确认原科研对话开始{label}。"
            elif notice == "pause_evidence":
                result = ("暂停评估尚未派发。请按原请求核对原会话、执行归属、GPU 释放与共享账本结算，"
                          "结果未知先对账，勿重复申请算力。")
            elif notice == "unverified":
                result = ("暂时无法核实登记。请按原运行根核对 external-colab-wake-status 和原会话，"
                          "不要重复提交训练。")
            elif notice == "blocked" and action is None and status == "cancelled":
                result = ("原会话不可用，侧车已停止等待。请核对 external-colab-wake-status，"
                          "待状态明确后手动接续，勿重提训练。")
            elif notice == "blocked":
                reason = "暂时无法核实登记" if action is None else "未能派发"
                result = (f"{reason}，请核对原会话与 external-colab-wake-status，"
                          "手动接续前先取消侧车等待并核对在途消息，勿重提训练。")
            else:
                result = ("未确认原对话启动，侧车不会重发。请核对原会话与 external-colab-wake-status，"
                          "确定未启动后在原对话手动接续，勿重提训练。")
            content = (f"课题 {reg['project_id']} 的 Colab {target} {reg['target_id']} · {label}\n"
                       f"CloudCLI {entry} · {result}\n请求 {rid}")
            try:
                delivered = send_wechat("AutoResearch " + label, content)
            except NoticeDeliveryUnknown:
                continue
            with self.store.edit() as state:
                state["wakes"][rid]["notices"][notice] = "sent" if delivered else "disabled"

    def run(self):
        try:
            state = self.store.read()
            jobs = state.get("wakes", {})
            cursors = state.get("wake_poll", {}).get("recheck_after", {})
            fallback = []
            for job in jobs.values():
                if job["status"] in SENT and not self.stop.is_set():
                    self._process(job, None)
            for root in self.config.wake_roots:
                if self.stop.is_set():
                    break
                active = {rid: j for rid, j in jobs.items() if j["registration"]["root"] == root}
                exclude = [rid for rid, j in active.items() if j["status"] in DONE | SENT]
                try:
                    data = self._read(root, "external-colab-wake-pending",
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
                        active.setdefault(rid, dict(registration=reg, status="waiting",
                                                    diagnosis_capable=view.get("diagnosis_capable") is True,
                                                    pause_assessment_capable=view.get("pause_assessment_capable") is True))
                except Exception:
                    self.report["roots"][root] = "read_unavailable"
                    views = {}
                missing = []
                for rid, job in active.items():
                    if self.stop.is_set():
                        break
                    if job["status"] in DONE | SENT:
                        continue
                    if rid in views:
                        self._process(job, views[rid], pending_enabled=data.get("diagnosis_enabled", True) is True)
                    elif rid in jobs:
                        missing.append(rid)
                # Missing from pending can also mean cancellation. Rotate through
                # known waits only, after all healthy roots have had their turn.
                if missing:
                    after = cursors.get(root, "")
                    batch = sorted(missing, key=lambda rid: (rid <= after, rid))[:STATUS_BATCH]
                    self.report.setdefault("recheck_after", {})[root] = batch[-1]
                    fallback.extend(active[rid] for rid in batch)
            for job in fallback:
                if self.stop.is_set():
                    break
                self._process(job, None)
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
