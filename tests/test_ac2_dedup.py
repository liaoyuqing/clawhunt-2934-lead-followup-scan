"""AC2：同一线索连续跑 3 次只产生 1 条同级事件；跨到下一等级再产生 1 条。

去重真相源是工单要求的 overdue_level_notified：跟进时限被顺延或重置时由
crm.leads.service 清空该列，新时限从 L1 重新计发。扫描侧额外用
overdue_notified_due_at 做兜底，覆盖「有人绕过 service 直接改 due」的情况。
"""

from __future__ import annotations

import datetime as dt

from sqlalchemy import select, text

from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.leads.service import reschedule_follow_up, reset_follow_up, reset_overdue_notified
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


def _events(session) -> list[OutboxEvent]:
    """按等级与事件时间稳定排序，避免同一事务内 created_at 相同导致顺序不确定。"""
    return list(
        session.execute(
            select(OutboxEvent).order_by(
                OutboxEvent.payload["overdue_level"].as_integer(), OutboxEvent.created_at
            )
        ).scalars().all()
    )


def _state(session) -> tuple[int | None, dt.datetime | None, dt.datetime | None]:
    row = session.execute(
        select(
            Lead.overdue_level_notified,
            Lead.overdue_notified_due_at,
            Lead.follow_up_due_at,
        )
    ).one()
    return (row.overdue_level_notified, row.overdue_notified_due_at, row.follow_up_due_at)


def test_ac2_three_runs_single_event_then_escalate(db) -> None:
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    # 连续跑三次，同一等级（L1）只发一次
    for index in range(3):
        with db.session() as session:
            stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
        assert stats.events_total == (1 if index == 0 else 0), "只第一次发"

    with db.session() as session:
        events = _events(session)
        assert len(events) == 1, "同一线索同一等级应只发 1 条事件"
        assert events[0].payload["overdue_level"] == 1
        assert session.execute(select(Lead.overdue_level_notified)).scalar_one() == 1

    # 时间推进到 L2 区间：应新增 1 条 L2 事件，列值推进到 2
    later = FROZEN_NOW + dt.timedelta(hours=30)
    with db.session() as session:
        stats = scan_once(session, now=later, thresholds=THRESHOLDS)
    assert stats.events == {1: 0, 2: 1, 3: 0}

    with db.session() as session:
        events = _events(session)
        assert len(events) == 2
        assert [e.payload["overdue_level"] for e in events] == [1, 2]
        assert session.execute(select(Lead.overdue_level_notified)).scalar_one() == 2

    # 继续推进到 L3：再新增 1 条
    much_later = FROZEN_NOW + dt.timedelta(hours=80)
    with db.session() as session:
        stats = scan_once(session, now=much_later, thresholds=THRESHOLDS)
    assert stats.events == {1: 0, 2: 0, 3: 1}

    with db.session() as session:
        events = _events(session)
        assert [e.payload["overdue_level"] for e in events] == [1, 2, 3]
        assert session.execute(select(Lead.overdue_level_notified)).scalar_one() == 3


def test_ac2_repeat_runs_at_l2_do_not_repeat(db) -> None:
    """已在 L2 的线索再跑两次仍然只有那一条 L2 事件。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    for _ in range(2):
        with db.session() as session:
            scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    with db.session() as session:
        events = _events(session)
        assert len(events) == 1
        assert events[0].payload["overdue_level"] == 2


def test_ac2_reschedule_clears_notified_columns(db) -> None:
    """service 顺延跟进时限：同一 UPDATE 里把等级列与已发时限一起清空。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        changed = reschedule_follow_up(session, [lead["id"]], new_due)
        assert changed == 1
        level, notified_due, due = _state(session)
        assert level is None, "顺延后已发等级必须清空"
        assert notified_due is None
        assert due == new_due


def test_ac2_reschedule_makes_next_period_start_from_l1(db) -> None:
    """跟进时限被顺延后，新一轮从 L1 重新计发（工单要求的主路径）。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        reschedule_follow_up(session, [lead["id"]], new_due)

    # 新时限又逾期 30 分钟：重新发 L1
    with db.session() as session:
        stats = scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        )
    assert stats.events == {1: 1, 2: 0, 3: 0}
    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2]
        level, notified_due, _ = _state(session)
        assert (level, notified_due) == (1, new_due)


def test_ac2_reset_follow_up_clears_due_too(db) -> None:
    """reset_follow_up：线索回到「待首次跟进」，due 与等级列都为空，不再产生事件。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        assert reset_follow_up(session, [lead["id"]]) == 1
        level, notified_due, due = _state(session)
        assert (level, notified_due, due) == (None, None, None)
        assert scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS).events_total == 0


def test_ac2_reset_overdue_notified_keeps_due(db) -> None:
    """reset_overdue_notified：只清空去重列、不动跟进时限（例如换负责人）。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        assert reset_overdue_notified(session, [lead["id"]]) == 1
        level, notified_due, due = _state(session)
        assert (level, notified_due) == (None, None)
        assert due == lead["follow_up_due_at"]

    # 同一时限内等级列被清空 → 下一轮重新发 L1（清空就是工单给的「重新计发」语义）
    with db.session() as session:
        assert scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS).events == {
            1: 1,
            2: 0,
            3: 0,
        }


def test_ac2_reschedule_back_to_the_same_value_still_emits_l1(db) -> None:
    """把跟进时限重置回**与上次发事件时完全相同的值**：service 清空等级列 → 仍补发 L1。

    这是「重置回旧值」这件事的正解：不靠比较 due 的值，而靠 service 在改写时限时
    把 overdue_level_notified 清空。值相等也不影响，因为去重列已经是 NULL。
    """
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        assert scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS).events == {
            1: 1,
            2: 0,
            3: 0,
        }

    with db.session() as session:
        _, _, sent_due = _state(session)

    # 先顺延到另一段时限，再重置回发事件时那个一模一样的 due
    with db.session() as session:
        reschedule_follow_up(session, [lead["id"]], FROZEN_NOW + dt.timedelta(hours=100))
    with db.session() as session:
        reschedule_follow_up(session, [lead["id"]], sent_due)

    with db.session() as session:
        level, notified_due, due = _state(session)
        assert due == sent_due, "重置后的 due 与上次发事件时完全相等"
        assert (level, notified_due) == (None, None), "service 已清空等级列"

    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.events == {1: 1, 2: 0, 3: 0}, (
        "due 值相等但 service 已清空等级列：新时限必须补发 L1"
    )
    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 1]


def test_ac2_bypassing_service_is_caught_by_due_comparison(db) -> None:
    """兜底：绕过 service 直接 UPDATE 改 due（等级列仍是旧值 3），新时限也要补发 L1。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        assert scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS).events == {
            1: 0,
            2: 0,
            3: 1,
        }

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        session.execute(
            text("UPDATE crm_lead SET follow_up_due_at = :due, overdue_level_notified = 3"),
            {"due": new_due},
        )

    with db.session() as session:
        stats = scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        )
    assert stats.processed == 1
    assert stats.events == {1: 1, 2: 0, 3: 0}, (
        "时限被绕过 service 改写后，旧等级 3 不得压制新时限的 L1"
    )
    with db.session() as session:
        level, notified_due, _ = _state(session)
        assert (level, notified_due) == (1, new_due)
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 3]


def test_ac2_bypass_then_normal_escalation(db) -> None:
    """兜底补发 L1 之后，同一时限内仍按 L1 -> L2 正常推进（不是每次都发）。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        session.execute(
            text("UPDATE crm_lead SET follow_up_due_at = :due"), {"due": new_due}
        )

    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        ).events == {1: 1, 2: 0, 3: 0}
    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(minutes=45), thresholds=THRESHOLDS
        ).events_total == 0
    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(hours=30), thresholds=THRESHOLDS
        ).events == {1: 0, 2: 1, 3: 0}
    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2, 3]


def test_ac2_same_period_dedup_survives_due_column_echo(db) -> None:
    """同一时限内把 due 原值再写一遍（值不变）不算新时限，仍然只发 1 条。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        session.execute(
            text("UPDATE crm_lead SET follow_up_due_at = follow_up_due_at")
        )
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.events_total == 0
    with db.session() as session:
        assert len(_events(session)) == 1


def test_ac2_clock_rollback_does_not_lower_notified_level(db) -> None:
    """时间回拨到 L1 区间：列值不下降，也不会重复发 L1 事件。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
        rolled_back = scan_once(session, now=FROZEN_NOW - dt.timedelta(hours=29), thresholds=THRESHOLDS)
    assert rolled_back.events_total == 0
    with db.session() as session:
        assert session.execute(select(Lead.overdue_level_notified)).scalar_one() == 2
        assert len(_events(session)) == 1


def test_ac2_mixed_batch_partial_escalation(db) -> None:
    """一批里同时存在「已发同级」与「需要升级」的线索，只有后者产生事件。"""
    stale = make_lead(minutes_overdue=30, notified=1)
    escalating = make_lead(minutes_overdue=30 * 60, notified=1)
    fresh = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [stale, escalating, fresh])
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    assert stats.scanned == 3
    assert stats.events == {1: 0, 2: 1, 3: 1}
    with db.session() as session:
        levels = sorted(e.payload["overdue_level"] for e in _events(session))
        assert levels == [2, 3]
