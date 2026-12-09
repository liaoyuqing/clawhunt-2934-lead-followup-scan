"""AC2：同一线索连续跑 3 次只产生 1 条同级事件；跨到下一等级再产生 1 条。

去重只有一层，就是工单要求的 `overdue_level_notified`：

- 判定：列值为空、或已发等级低于当前等级，才发事件；
- 恰好一次：`_claim_levels` 的条件 UPDATE 与事件 INSERT 由调用方在**同一个
  `session.commit()`** 里提交，中途崩溃整体回滚——列值回到旧值、事件一并消失，
  重跑时判定照旧命中，仍然只写一条。不需要幂等键，也不需要第二列。
- 跟进时限被顺延或重置时，`crm.leads.service` 把这一列清空，清空即代表进入新窗口，
  新时限从 L1 重新计发；因此「重置后同等级再来一条」是**预期行为**，不是重复。
"""

from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import func, select, text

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


def _count(session) -> int:
    return session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one()


def _levels(session) -> list[int]:
    return [e.payload["overdue_level"] for e in _events(session)]


def _state(session) -> tuple[int | None, dt.datetime | None]:
    row = session.execute(
        select(Lead.overdue_level_notified, Lead.follow_up_due_at)
    ).one()
    return (row.overdue_level_notified, row.follow_up_due_at)


def _run(db, now=FROZEN_NOW):
    with db.session() as session:
        return scan_once(session, now=now, thresholds=THRESHOLDS)


def test_ac2_three_runs_single_event_then_escalate(db) -> None:
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    # 连续跑三次，同一等级（L1）只发一次
    for index in range(3):
        stats = _run(db)
        assert stats.events_total == (1 if index == 0 else 0), "只第一次发"

    with db.session() as session:
        events = _events(session)
        assert len(events) == 1, "同一线索同一等级应只发 1 条事件"
        assert events[0].payload["overdue_level"] == 1
        assert _state(session)[0] == 1

    # 时间推进到 L2 区间：应新增 1 条 L2 事件，列值推进到 2
    later = FROZEN_NOW + dt.timedelta(hours=30)
    assert _run(db, later).events == {1: 0, 2: 1, 3: 0}

    with db.session() as session:
        assert _levels(session) == [1, 2]
        assert _state(session)[0] == 2

    # 继续推进到 L3：再新增 1 条
    much_later = FROZEN_NOW + dt.timedelta(hours=80)
    assert _run(db, much_later).events == {1: 0, 2: 0, 3: 1}

    with db.session() as session:
        assert _levels(session) == [1, 2, 3]
        assert _state(session)[0] == 3


def test_ac2_repeat_runs_at_l2_do_not_repeat(db) -> None:
    """已在 L2 的线索再跑两次仍然只有那一条 L2 事件。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    for _ in range(2):
        _run(db)
    with db.session() as session:
        events = _events(session)
        assert len(events) == 1
        assert events[0].payload["overdue_level"] == 2


def test_ac2_reschedule_clears_notified_column(db) -> None:
    """service 顺延跟进时限：同一 UPDATE 里把已发等级清空。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    new_due = FROZEN_NOW + dt.timedelta(hours=5)
    with db.session() as session:
        assert reschedule_follow_up(session, [lead["id"]], new_due) == 1
        level, due = _state(session)
        assert level is None, "顺延后已发等级必须清空"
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
    stats = _run(db, new_due + dt.timedelta(minutes=30))
    assert stats.events == {1: 1, 2: 0, 3: 0}
    with db.session() as session:
        assert _levels(session) == [1, 2]
        assert _state(session) == (1, new_due)


def test_ac2_reset_follow_up_clears_due_too(db) -> None:
    """reset_follow_up：线索回到「待首次跟进」，due 与等级列都为空，不再产生事件。"""
    lead = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        assert reset_follow_up(session, [lead["id"]]) == 1
        assert _state(session) == (None, None)
    assert _run(db).events_total == 0


def test_ac2_reset_overdue_notified_keeps_due(db) -> None:
    """reset_overdue_notified：只清空去重列、不动跟进时限（例如换负责人后重新计发）。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        assert reset_overdue_notified(session, [lead["id"]]) == 1
        level, due = _state(session)
        assert level is None
        assert due == lead["follow_up_due_at"]

    # 清空即新窗口：同一时限再扫一次按 L1 重新计发一条（预期行为）
    assert _run(db).events_total == 1
    with db.session() as session:
        assert _levels(session) == [1, 1]
        assert _state(session)[0] == 1


def test_reset_to_the_same_due_still_emits_l1(db) -> None:
    """把跟进时限重置回与上次发事件时完全相同的值：service 清空 → 再发一条 L1。

    这是预期行为而不是重复：`overdue_level_notified` 被清空就代表「进入新的一段
    跟进窗口」，新窗口的第一条事件只能是 L1。工单原文的机制就是这样——去重的作用域
    是「一个跟进时限窗口」，不是「一条线索的永久历史」。
    """
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        assert scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS).events_total == 1

    with db.session() as session:
        sent_due = _state(session)[1]

    # 先顺延到另一段时限，再重置回发事件时那个一模一样的 due（service 会清空等级列）
    with db.session() as session:
        reschedule_follow_up(session, [lead["id"]], FROZEN_NOW + dt.timedelta(hours=100))
    with db.session() as session:
        reschedule_follow_up(session, [lead["id"]], sent_due)
    with db.session() as session:
        level, due = _state(session)
        assert due == sent_due, "重置后的 due 与上次发事件时完全相等"
        assert level is None, "service 已清空等级列"

    stats = _run(db)
    assert stats.processed == 1
    assert stats.events_total == 1, "列被清空 → 新窗口 → 再发一条 L1（预期）"
    with db.session() as session:
        assert _levels(session) == [1, 1]
        assert _state(session)[0] == 1


def test_crash_inside_the_transaction_rolls_back_both(db, monkeypatch) -> None:
    """事务中途崩：列推进与事件写入一起回滚，重跑之后恰好一条。

    把事件写入换成抛异常，模拟「条件 UPDATE 执行完、INSERT 之前进程退出」。
    因为 UPDATE 与 INSERT 同属一个事务，回滚后列仍是 NULL、事件表 0 条；
    再正常跑一次，列变 1、事件恰好 1 条——这就是「崩溃不重复」的直接证据。
    """

    def _boom(session, events):
        raise RuntimeError("模拟写事件前崩溃")

    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    monkeypatch.setattr("crm.jobs.scan._insert_events", _boom)
    with pytest.raises(RuntimeError):
        _run(db)
    monkeypatch.undo()

    with db.session() as session:
        assert _state(session)[0] is None, "回滚后去重列必须还是 NULL"
        assert _count(session) == 0, "回滚后事件表必须 0 条"

    stats = _run(db)
    assert stats.events_total == 1, "重跑恰好补一条"
    with db.session() as session:
        assert _state(session)[0] == 1
        assert _count(session) == 1
        assert _levels(session) == [1]


def test_ac2_same_period_dedup_survives_due_column_echo(db) -> None:
    """同一时限内把 due 原值再写一遍（值不变、等级列不清）仍然只发 1 条。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        session.execute(text("UPDATE crm_lead SET follow_up_due_at = follow_up_due_at"))
    assert _run(db).events_total == 0
    with db.session() as session:
        assert _count(session) == 1


def test_ac2_clock_rollback_does_not_lower_notified_level(db) -> None:
    """时间回拨到 L1 区间：列值不下降，也不会重复发 L1 事件。"""
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert _run(db, FROZEN_NOW - dt.timedelta(hours=29)).events_total == 0
    with db.session() as session:
        assert _state(session)[0] == 2
        assert _count(session) == 1


def test_ac2_mixed_batch_partial_escalation(db) -> None:
    """一批里同时存在「已发同级」与「需要升级」的线索，只有后者产生事件。"""
    stale = make_lead(minutes_overdue=30, notified=1)
    escalating = make_lead(minutes_overdue=30 * 60, notified=1)
    fresh = make_lead(minutes_overdue=80 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [stale, escalating, fresh])
    stats = _run(db)
    assert stats.scanned == 3
    assert stats.events == {1: 0, 2: 1, 3: 1}
    with db.session() as session:
        assert sorted(_levels(session)) == [2, 3]
