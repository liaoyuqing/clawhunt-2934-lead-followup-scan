"""AC2：同一线索连续跑 3 次只产生 1 条同级事件；跨到下一等级再产生 1 条。"""

from __future__ import annotations

import datetime as dt

from sqlalchemy import select, text

from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.leads.service import reset_overdue_notified
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


def _events(session) -> list[OutboxEvent]:
    """按事件时间与等级稳定排序，避免同一事务内 created_at 相同导致顺序不确定。"""
    return list(
        session.execute(
            select(OutboxEvent).order_by(
                OutboxEvent.payload["overdue_level"].as_integer(), OutboxEvent.created_at
            )
        ).scalars().all()
    )


def test_ac2_three_runs_single_event_then_escalate(db) -> None:
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    # 连续跑三次，同一等级（L1）只发一次
    for _ in range(3):
        with db.session() as session:
            stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
        assert stats.scanned == 1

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


def test_ac2_reset_makes_next_window_start_from_l1(db) -> None:
    """跟进时限被重置（service 置空并改写 due）后，新一轮从 L1 重新计发。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        changed = reset_overdue_notified(session, [lead["id"]], new_due_at=new_due)
    assert changed == 1

    with db.session() as session:
        row = session.execute(
            select(
                Lead.overdue_level_notified,
                Lead.overdue_notified_due_at,
                Lead.follow_up_due_at,
            )
        ).one()
        assert row.overdue_level_notified is None
        assert row.overdue_notified_due_at is None
        assert row.follow_up_due_at == new_due

    # 新时限又逾期 30 分钟：重新发 L1
    with db.session() as session:
        stats = scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        )
    assert stats.events == {1: 1, 2: 0, 3: 0}
    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2]


def test_ac2_due_reset_without_service_still_emits_new_l1(db) -> None:
    """漏报回归：已发 L3 的线索，跟进时限被直接改写（**不调用** reset 函数），
    新时限再次逾期 30 分钟时必须重新产生一条 L1 事件，而不是被旧等级 3 压制跳过。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        first = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert first.events == {1: 0, 2: 0, 3: 1}

    # 有人把跟进时限顺延到未来，但**没有**调用 reset_overdue_notified：
    # 列里仍然留着 3，旧实现会认为「已发 L3，L1/L2/L3 都不必再发」，新窗口一条事件都没有。
    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        session.execute(
            text("UPDATE crm_lead SET follow_up_due_at = :due, overdue_level_notified = 3"),
            {"due": new_due},
        )

    # 时间推进到新时限之后 30 分钟：这是新窗口里的 L1
    with db.session() as session:
        stats = scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        )
    assert stats.processed == 1
    assert stats.events == {1: 1, 2: 0, 3: 0}, (
        "时限被改写后旧等级不再压制新窗口：必须补发一条新的 L1 事件"
    )

    with db.session() as session:
        row = session.execute(
            select(Lead.overdue_level_notified, Lead.overdue_notified_due_at)
        ).one()
        assert row.overdue_level_notified == 1
        assert row.overdue_notified_due_at == new_due
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 3]


def test_ac2_new_l1_window_then_normal_escalation(db) -> None:
    """新窗口补发 L1 之后，后续升级仍按 L1 -> L2 -> L3 正常推进（不是每次都发）。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        session.execute(
            text("UPDATE crm_lead SET follow_up_due_at = :due"), {"due": new_due}
        )

    # 新窗口 L1
    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(minutes=30), thresholds=THRESHOLDS
        ).events == {1: 1, 2: 0, 3: 0}
    # 同一窗口再跑：不发
    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(minutes=45), thresholds=THRESHOLDS
        ).events_total == 0
    # 新窗口里升到 L2：发一条
    with db.session() as session:
        assert scan_once(
            session, now=new_due + dt.timedelta(hours=30), thresholds=THRESHOLDS
        ).events == {1: 0, 2: 1, 3: 0}
    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2, 3]


def test_ac2_same_window_dedup_survives_due_column_echo(db) -> None:
    """同一时限窗口内，把 due 原值再写一遍（值不变）不算新窗口，仍然只发 1 条。"""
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
        levels = sorted(
            e.payload["overdue_level"] for e in _events(session)
        )
        assert levels == [2, 3]
