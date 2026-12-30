"""Provider-neutral events and quota facts. Timestamps are Unix seconds in UTC."""
from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True)
class AccountScope:
    provider: str
    account_ref: str
    meter: str


@dataclass(frozen=True)
class MeterScope:
    """A quota group within an independent, single-instance state store."""
    provider: str
    meter: str


QuotaScope = AccountScope | MeterScope


@dataclass(frozen=True)
class Capability:
    provider: str
    status: str
    quota_read: bool = False
    structured_terminal: bool = False
    notes: tuple[str, ...] = ()


@dataclass(frozen=True)
class QuotaWindow:
    bucket_id: str
    window_id: str
    kind: str
    duration_minutes: int | None = None
    used_percent: float | None = None
    remaining: float | None = None
    resets_at: float | None = None
    applies_to: tuple[str, ...] = ()
    reached_type: str | None = None


@dataclass(frozen=True)
class QuotaSnapshot:
    provider: str
    scope: QuotaScope | None
    observed_at: float
    status: str
    windows: tuple[QuotaWindow, ...] = ()
    source: str = ""
    reason: str | None = None


@dataclass(frozen=True)
class Session:
    app_id: str
    provider: str
    project_id: str
    project_name: str
    project_path: str
    title: str
    provider_id: str | None = None
    model: str | None = None
    effort: str | None = None
    permission_mode: str | None = None
    scope: QuotaScope | None = None
    effective_options: dict | None = None
    latest_turn_id: str | None = None
    latest_status: str | None = None
    running: bool | None = None
    archived: bool | None = None
    background_active: bool | None = None
    settings_verified: bool = False
    settings_reason: str | None = None


@dataclass(frozen=True)
class RunEvent:
    session: Session
    kind: str
    observed_at: float
    run_id: str | None = None
    turn_id: str | None = None
    coverage_complete: bool = False
    error_code: str | None = None
    bucket_ids: tuple[str, ...] = ()
    retry_at: float | None = None
    confirmed: bool = False
    native_step: int | None = None
    started_at: float | None = None
    codex_turn_complete: bool = False


@dataclass(frozen=True)
class Interruption:
    kind: str
    bucket_ids: tuple[str, ...] = ()
    retry_at: float | None = None
    source: str = ""
    confirmed: bool = False
    resumable: bool = True


@dataclass(frozen=True)
class Decision:
    status: str
    reason: str
    next_check_at: float | None = None
    blocking_windows: tuple[QuotaWindow, ...] = ()


class ProviderAdapter(Protocol):
    def capabilities(self) -> Capability: ...
    def classify_terminal(self, event: RunEvent) -> Interruption | None: ...
    def read_quota(self, scope: QuotaScope | None) -> QuotaSnapshot: ...
    def decide_readiness(
        self, interruption: Interruption, snapshot: QuotaSnapshot, session: Session, now: float,
    ) -> Decision: ...
    def validate_resume(self, session: Session) -> Decision: ...


def provider_capability(provider: str) -> Capability:
    if provider in {"claude", "opencode", "cursor"}:
        return Capability(provider, "unverified", notes=("CloudCLI 有注册，额度与运行契约待验收",))
    return Capability(provider, "unsupported", notes=("无已验证的 CloudCLI 额度适配器",))
