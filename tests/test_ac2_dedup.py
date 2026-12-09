"""AC2：同一线索连续跑 3 次只产生 1 条同级事件；跨到下一等级再产生 1 条。

去重有两道：
1. 工单要求的 `overdue_level_notified`（跟进时限被顺延或重置时由 crm.leads.service 清空）；
2. 事件表的幂等键 `dedup_key` + 部分唯一索引，保证同一线索同一等级同一跟进时限只有一行。

第 2 道是「条件 UPDATE 放行但事件已经存在」时的最后防线：即使去重列被清空、条件更新
再次放行（例如时限被重置回与上一段完全相同的值），也不会写出第二条同样的
事件。
"""

from __future__ import annotations

import datetime as dt
import uuid

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError

from crm.jobs.scan import dedup_key, scan_once
from crm.leads.overdue import OverdueThresholds
from crm.leads.service import reschedule_follow_up, reset_follow_up, reset_overdue_notified
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, ORG, make_lead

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
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2]
        assert _state(session)[0] == 2

    # 继续推进到 L3：再新增 1 条
    much_later = FROZEN_NOW + dt.timedelta(hours=80)
    assert _run(db, much_later).events == {1: 0, 2: 0, 3: 1}

    with db.session() as session:
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2, 3]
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
        assert [e.payload["overdue_level"] for e in _events(session)] == [1, 2]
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
    """reset_overdue_notified：只清空去重列、不动跟进时限（例如换负责人）。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        assert reset_overdue_notified(session, [lead["id"]]) == 1
        level, due = _state(session)
        assert level is None
        assert due == lead["follow_up_due_at"]

    # 同一时限内等级列被清空 → 条件更新放行，但同一 dedup_key 已存在，事件数不增
    stats = _run(db)
    assert stats.events_total == 0, "清空去重列不等于重复发送：幂等键挡住第二条"
    with db.session() as session:
        assert _count(session) == 1


def test_reset_to_the_same_due_does_not_duplicate_the_event(db) -> None:
    """把跟进时限重置回**与上次发事件时完全相同的值**：条件更新放行，幂等键挡住重复。

    这是本单对「重置回旧值」这件事的回答：service 清空等级列代表进入新窗口，
    扫描侧据此放行；而同一 (线索, 等级, 时限) 的事件行已经存在，唯一索引 +
    ON CONFLICT DO NOTHING 保证不会写出第二条同样的 crm.lead.followup_overdue。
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
    assert stats.processed == 1, "线索确实被扫到并走了条件更新"
    assert stats.events_total == 0, "同一 dedup_key 已存在：不得重复发事件"
    with db.session() as session:
        assert _count(session) == 1
        assert [e.payload["overdue_level"] for e in _events(session)] == [1]
        # 等级列被条件更新推进回 1（代表本窗口已经发过）
        assert _state(session)[0] == 1


def test_replay_after_crash_does_not_duplicate(db) -> None:
    """崩溃重入：事件行已在库里、去重列却没推进，再跑整轮扫描也不产生第二条。"""
    lead = make_lead(minutes_overdue=30)
    due = lead["follow_up_due_at"]
    key = dedup_key(lead["id"], 1, due)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        # 模拟「上一次运行把事件写进去了、但去重列留在 NULL」的重入现场
        session.execute(
            OutboxEvent.__table__.insert(),
            [
                {
                    "id": uuid.uuid4(),
                    "org_id": ORG,
                    "event_type": "crm.lead.followup_overdue",
                    "dedup_key": key,
                    "payload": {"lead_id": str(lead["id"]), "overdue_level": 1},
                }
            ],
        )

    stats = _run(db)
    assert stats.processed == 1
    assert stats.events_total == 0, "幂等键命中，本轮不得再写一条"
    with db.session() as session:
        assert _count(session) == 1


def test_duplicate_dedup_key_is_rejected_by_the_unique_index(db) -> None:
    """不带 ON CONFLICT 的重复插入必须被部分唯一索引拒绝（证明约束真实存在）。"""
    lead = make_lead(minutes_overdue=30)
    due = lead["follow_up_due_at"]
    key = dedup_key(lead["id"], 1, due)

    def _row() -> dict[str, object]:
        return {
            "id": uuid.uuid4(),
            "org_id": ORG,
            "event_type": "crm.lead.followup_overdue",
            "dedup_key": key,
            "payload": {"lead_id": str(lead["id"]), "overdue_level": 1},
        }

    # 第一行单独提交，确保它是既成事实（否则回滚会把两条一起撤掉）
    with db.session() as session:
        session.execute(OutboxEvent.__table__.insert(), [_row()])

    with db.session() as session, pytest.raises(IntegrityError):
        session.execute(OutboxEvent.__table__.insert(), [_row()])
        session.flush()

    with db.session() as session:
        assert _count(session) == 1, "重复键被拒绝，库里仍只有第一行"


def test_null_dedup_key_rows_are_allowed_twice(db) -> None:
    """部分唯一索引只约束非空键：dedup_key 为空的历史行不受影响（双向可迁移）。"""
    with db.session() as session:
        session.execute(
            OutboxEvent.__table__.insert(),
            [
                {"id": uuid.uuid4(), "org_id": ORG, "event_type": "legacy",
                 "dedup_key": None, "payload": {"n": 1}},
                {"id": uuid.uuid4(), "org_id": ORG, "event_type": "legacy",
                 "dedup_key": None, "payload": {"n": 2}},
            ],
        )
    with db.session() as session:
        assert _count(session) == 2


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
        assert sorted(e.payload["overdue_level"] for e in _events(session)) == [2, 3]
