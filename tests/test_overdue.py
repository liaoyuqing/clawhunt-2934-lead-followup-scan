"""分级判定纯函数：边界、非法参数。"""

from __future__ import annotations

import datetime as dt
import math

import pytest

from crm.leads.overdue import (
    LEVEL_L1,
    LEVEL_L2,
    LEVEL_L3,
    OverdueThresholds,
    build_payload,
    overdue_level,
    overdue_minutes,
)

DEFAULT = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


@pytest.mark.parametrize(
    ("minutes", "expected"),
    [
        (0, LEVEL_L1),
        (1, LEVEL_L1),
        (29, LEVEL_L1),
        (30, LEVEL_L1),
        (23 * 60 + 59, LEVEL_L1),   # 23h59m 仍是 L1
        (24 * 60, LEVEL_L2),        # 恰好 24h 归 L2
        (30 * 60, LEVEL_L2),
        (71 * 60 + 59, LEVEL_L2),   # 71h59m 仍是 L2
        (72 * 60, LEVEL_L3),        # 恰好 72h 归 L3
        (80 * 60, LEVEL_L3),
    ],
)
def test_level_boundaries(minutes: int, expected: int) -> None:
    assert overdue_level(minutes, DEFAULT) == expected


def test_ac1_three_leads_levels() -> None:
    """AC1：30 分钟 / 30 小时 / 80 小时分别落到 L1 / L2 / L3。"""
    assert overdue_level(30, DEFAULT) == LEVEL_L1
    assert overdue_level(30 * 60, DEFAULT) == LEVEL_L2
    assert overdue_level(80 * 60, DEFAULT) == LEVEL_L3


def test_overdue_minutes_floors_to_whole_minutes() -> None:
    due = dt.datetime(2026, 12, 9, 10, 0, tzinfo=dt.UTC)
    now = dt.datetime(2026, 12, 9, 10, 30, 59, tzinfo=dt.UTC)
    assert overdue_minutes(due, now) == 30


def test_overdue_minutes_zero_when_not_due() -> None:
    due = dt.datetime(2026, 12, 9, 12, 0, tzinfo=dt.UTC)
    now = dt.datetime(2026, 12, 9, 11, 0, tzinfo=dt.UTC)
    assert overdue_minutes(due, now) == 0


def test_overdue_minutes_requires_timezone() -> None:
    naive = dt.datetime(2026, 12, 9, 10, 0)
    aware = dt.datetime(2026, 12, 9, 12, 0, tzinfo=dt.UTC)
    with pytest.raises(ValueError):
        overdue_minutes(naive, aware)
    with pytest.raises(ValueError):
        overdue_minutes(aware, naive)


@pytest.mark.parametrize(("l2", "l3"), [(0, 72), (24, 24), (48, 24), (-1, 72)])
def test_thresholds_reject_invalid(l2: int, l3: int) -> None:
    with pytest.raises(ValueError):
        OverdueThresholds(l2_minutes=l2, l3_minutes=l3)


def test_custom_thresholds_are_honoured() -> None:
    """阈值可配置：4h / 12h 时 5 小时应归 L2。"""
    custom = OverdueThresholds(l2_minutes=4 * 60, l3_minutes=12 * 60)
    assert overdue_level(3 * 60, custom) == LEVEL_L1
    assert overdue_level(5 * 60, custom) == LEVEL_L2
    assert overdue_level(13 * 60, custom) == LEVEL_L3


def test_payload_contract() -> None:
    lead_id = __import__("uuid").UUID("33333333-3333-4333-8333-333333333333")
    owner = __import__("uuid").UUID("44444444-4444-4444-8444-444444444444")
    due = dt.datetime(2026, 12, 9, 10, 30, tzinfo=dt.UTC)
    payload = build_payload(lead_id, owner, due, 90, LEVEL_L2)
    assert payload == {
        "lead_id": str(lead_id),
        "owner_user_id": str(owner),
        "follow_up_due_at": "2026-12-09T10:30:00Z",
        "overdue_minutes": 90,
        "overdue_level": 2,
    }
    assert set(payload) == {
        "lead_id", "owner_user_id", "follow_up_due_at", "overdue_minutes", "overdue_level"
    }


def test_payload_without_owner() -> None:
    lead_id = __import__("uuid").UUID("55555555-5555-4555-8555-555555555555")
    due = dt.datetime(2026, 12, 9, 10, 30, tzinfo=dt.UTC)
    assert build_payload(lead_id, None, due, 30, LEVEL_L1)["owner_user_id"] is None


def test_minutes_is_int_not_float() -> None:
    due = dt.datetime(2026, 12, 9, 10, 0, tzinfo=dt.UTC)
    now = dt.datetime(2026, 12, 9, 12, 0, tzinfo=dt.UTC)
    value = overdue_minutes(due, now)
    assert isinstance(value, int)
    assert math.floor(value) == value == 120
