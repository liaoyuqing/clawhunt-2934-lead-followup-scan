"""超时分级判定与事件载荷组装（纯函数，便于冻结时间测试）。"""

from __future__ import annotations

import datetime as dt
import math
import uuid
from dataclasses import dataclass

LEVEL_L1 = 1
LEVEL_L2 = 2
LEVEL_L3 = 3

LEVEL_NAMES = {1: "L1", 2: "L2", 3: "L3"}
EVENT_TYPE = "crm.lead.followup_overdue"


@dataclass(frozen=True)
class OverdueThresholds:
    """分级阈值（分钟）。L1 不足 l2_minutes、L2 不足 l3_minutes、其余 L3。"""

    l2_minutes: int
    l3_minutes: int

    def __post_init__(self) -> None:
        if self.l2_minutes <= 0 or self.l3_minutes <= 0:
            raise ValueError("分级阈值必须为正整数分钟")
        if self.l3_minutes <= self.l2_minutes:
            raise ValueError("l3_minutes 必须大于 l2_minutes")


def overdue_minutes(due_at: dt.datetime, now: dt.datetime) -> int:
    """逾期整分钟数，向下取整；未逾期返回 0。"""
    if due_at.tzinfo is None:
        raise ValueError("follow_up_due_at 必须带时区")
    if now.tzinfo is None:
        raise ValueError("now 必须带时区")
    seconds = (now - due_at).total_seconds()
    if seconds <= 0:
        return 0
    return math.floor(seconds / 60.0)


def overdue_level(minutes: int, thresholds: OverdueThresholds) -> int:
    """不足 L2 阈值 -> L1；不足 L3 阈值 -> L2；其余 L3。

    边界按「不足」语义：恰好等于 l2_minutes 视为 L2，恰好等于 l3_minutes 视为 L3。
    """
    if minutes < thresholds.l2_minutes:
        return LEVEL_L1
    if minutes < thresholds.l3_minutes:
        return LEVEL_L2
    return LEVEL_L3


def is_new_window(
    notified: int | None,
    notified_due_at: dt.datetime | None,
    follow_up_due_at: dt.datetime,
) -> bool:
    """判断当前 follow_up_due_at 是否已不是「发过事件的那个跟进时限」。

    只要已发过事件（notified 非空）且记录的时限与当前时限不相等，就说明跟进时限
    被顺延/重置过：这是一段全新的窗口，等级要从 L1 重新计发，不能再拿旧等级压制。
    即使调用方忘了清空 overdue_level_notified，扫描任务也能自己识别出来。
    """
    if notified is None:
        return False
    return notified_due_at != follow_up_due_at


def level_name(level: int) -> str:
    try:
        return LEVEL_NAMES[level]
    except KeyError:
        raise ValueError(f"非法等级 {level}") from None


def isoformat_utc(value: dt.datetime) -> str:
    """统一输出 UTC ISO8601，带 Z 后缀。"""
    return value.astimezone(dt.UTC).isoformat().replace("+00:00", "Z")


def build_payload(
    lead_id: uuid.UUID,
    owner_user_id: uuid.UUID | None,
    follow_up_due_at: dt.datetime,
    minutes: int,
    level: int,
) -> dict[str, object]:
    """事件 payload：字段固定，序列化后可直接写入 jsonb。"""
    return {
        "lead_id": str(lead_id),
        "owner_user_id": None if owner_user_id is None else str(owner_user_id),
        "follow_up_due_at": isoformat_utc(follow_up_due_at),
        "overdue_minutes": int(minutes),
        "overdue_level": int(level),
    }
