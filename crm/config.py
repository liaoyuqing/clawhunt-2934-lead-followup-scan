"""运行配置：只从环境变量读取，启动时一次性校验。"""

from __future__ import annotations

import os
from dataclasses import dataclass, field

DEFAULT_LOCK_KEY = "crm:lock:lead_followup_scan"
DEFAULT_BATCH_SIZE = 500
DEFAULT_LOCK_TTL_SECONDS = 240
DEFAULT_L2_HOURS = 24
DEFAULT_L3_HOURS = 72


class ConfigError(RuntimeError):
    """配置非法：启动即失败，不做静默降级。"""


def _raw(name: str) -> str | None:
    value = os.environ.get(name)
    if value is None:
        return None
    value = value.strip()
    return value or None


def _positive_int(name: str, default: int) -> int:
    raw = _raw(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ConfigError(f"{name} 必须是正整数，实际收到 {raw!r}") from None
    if value <= 0:
        raise ConfigError(f"{name} 必须是正整数，实际收到 {value}")
    return value


def _required(name: str) -> str:
    raw = _raw(name)
    if raw is None:
        raise ConfigError(f"缺少必填环境变量 {name}")
    return raw


@dataclass(frozen=True)
class Settings:
    database_url: str = field(repr=False)
    redis_url: str = field(repr=False)
    l2_hours: int = DEFAULT_L2_HOURS
    l3_hours: int = DEFAULT_L3_HOURS
    batch_size: int = DEFAULT_BATCH_SIZE
    lock_ttl_seconds: int = DEFAULT_LOCK_TTL_SECONDS
    lock_key: str = DEFAULT_LOCK_KEY

    @property
    def l2_minutes(self) -> int:
        return self.l2_hours * 60

    @property
    def l3_minutes(self) -> int:
        return self.l3_hours * 60

    @property
    def lock_ttl_ms(self) -> int:
        return self.lock_ttl_seconds * 1000


def load_settings() -> Settings:
    l2 = _positive_int("CRM_LEAD_OVERDUE_L2_HOURS", DEFAULT_L2_HOURS)
    l3 = _positive_int("CRM_LEAD_OVERDUE_L3_HOURS", DEFAULT_L3_HOURS)
    if l3 <= l2:
        raise ConfigError(
            "CRM_LEAD_OVERDUE_L3_HOURS 必须大于 CRM_LEAD_OVERDUE_L2_HOURS，"
            f"实际收到 L2={l2}、L3={l3}"
        )
    ttl = _positive_int("CRM_SCAN_LOCK_TTL_SECONDS", DEFAULT_LOCK_TTL_SECONDS)
    if ttl < 60:
        raise ConfigError(f"CRM_SCAN_LOCK_TTL_SECONDS 不得小于 60，实际收到 {ttl}")
    return Settings(
        database_url=_required("CRM_DATABASE_URL"),
        redis_url=_required("CRM_REDIS_URL"),
        l2_hours=l2,
        l3_hours=l3,
        batch_size=_positive_int("CRM_SCAN_BATCH_SIZE", DEFAULT_BATCH_SIZE),
        lock_ttl_seconds=ttl,
        lock_key=_raw("CRM_SCAN_LOCK_KEY") or DEFAULT_LOCK_KEY,
    )
