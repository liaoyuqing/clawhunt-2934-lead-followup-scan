"""分批游标：1201 条跨三批不重不漏；相同 due 时间的复合游标；空库空跑。"""

from __future__ import annotations

import datetime as dt

import pytest
from sqlalchemy import func, select

from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, bulk_insert, bulk_leads, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


def test_cursor_paging_covers_1201_without_duplicates(db) -> None:
    rows = bulk_leads(1201, minutes_overdue=30)
    bulk_insert(db.engine, rows)

    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=500)
    assert stats.scanned == 1201
    assert stats.processed == 1201
    assert stats.batches == 3

    with db.session() as session:
        payloads = session.execute(select(OutboxEvent.payload)).scalars().all()
        assert len(payloads) == 1201
        lead_ids = [payload["lead_id"] for payload in payloads]
        assert len(set(lead_ids)) == 1201, "同一线索不应重复产生事件"
        assert set(lead_ids) == {str(row["id"]) for row in rows}


def test_cursor_paging_handles_identical_due_timestamps(db) -> None:
    """同一 due 时间的多条线索：靠 (due, id) 复合游标翻页不重不漏。"""
    due = FROZEN_NOW - dt.timedelta(minutes=45)
    rows = [make_lead(due_at=due) for _ in range(37)]
    bulk_insert(db.engine, rows)

    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=10)
    assert stats.scanned == 37
    assert stats.batches == 4
    assert stats.event_total == 37
    with db.session() as session:
        assert session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one() == 37


def test_ordering_is_oldest_first(db) -> None:
    """按 follow_up_due_at 升序处理：最早逾期的最先拿到事件。"""
    rows = [
        make_lead(minutes_overdue=80 * 60),
        make_lead(minutes_overdue=30),
        make_lead(minutes_overdue=30 * 60),
    ]
    bulk_insert(db.engine, rows)

    # batch_size=1：每批独立事务提交，created_at 才具备先后可比性
    with db.session() as session:
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=1)
    with db.session() as session:
        payloads = session.execute(
            select(OutboxEvent.payload).order_by(OutboxEvent.created_at)
        ).scalars().all()
    assert [p["overdue_minutes"] for p in payloads] == [4800, 1800, 30]


def test_batch_size_validation(db) -> None:
    with db.session() as session, pytest.raises(ValueError):
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=0)


def test_requires_timezone_aware_now(db) -> None:
    with db.session() as session, pytest.raises(ValueError):
        scan_once(session, now=dt.datetime(2026, 12, 9, 12, 0), thresholds=THRESHOLDS)


def test_empty_database_is_clean_noop(db) -> None:
    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.scanned == 0
    assert stats.processed == 0
    assert stats.batches == 0
    assert stats.event_total == 0
