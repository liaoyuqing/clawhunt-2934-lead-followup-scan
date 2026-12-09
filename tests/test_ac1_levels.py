"""AC1：冻结时间下，30 分钟 / 30 小时 / 80 小时三条线索各产生对应等级事件。"""

from __future__ import annotations

import datetime as dt

from sqlalchemy import func, select, text

from crm.jobs.scan import scan_once
from crm.leads.overdue import (
    EVENT_TYPE,
    LEVEL_L1,
    LEVEL_L2,
    LEVEL_L3,
    OverdueThresholds,
)
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


def _count_events(session) -> int:
    return session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one()


def test_ac1_three_overdue_levels(db) -> None:
    leads = [
        make_lead(minutes_overdue=30),
        make_lead(minutes_overdue=30 * 60),
        make_lead(minutes_overdue=80 * 60),
    ]
    with db.session() as session:
        session.execute(Lead.__table__.insert(), leads)
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    assert stats.scanned == 3
    assert stats.processed == 3
    assert stats.events == {LEVEL_L1: 1, LEVEL_L2: 1, LEVEL_L3: 1}

    with db.session() as session:
        events = session.execute(select(OutboxEvent)).scalars().all()
        assert len(events) == 3
        assert {e.event_type for e in events} == {EVENT_TYPE}
        by_level = {e.payload["overdue_level"]: e.payload for e in events}
        assert by_level[1]["overdue_minutes"] == 30
        assert by_level[2]["overdue_minutes"] == 30 * 60
        assert by_level[3]["overdue_minutes"] == 80 * 60
        assert by_level[1]["lead_id"] == str(leads[0]["id"])
        assert by_level[2]["lead_id"] == str(leads[1]["id"])
        assert by_level[3]["lead_id"] == str(leads[2]["id"])
        assert all(e.published_at is None for e in events)
        assert all(e.org_id == leads[0]["org_id"] for e in events)

        notified = session.execute(select(Lead.overdue_level_notified)).scalars().all()
        assert sorted(notified) == [1, 2, 3]


def test_ac1_payload_fields_complete(db) -> None:
    lead = make_lead(minutes_overdue=30 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
        scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    with db.session() as session:
        payload = session.execute(select(OutboxEvent.payload)).scalar_one()
    assert set(payload) == {
        "lead_id",
        "owner_user_id",
        "follow_up_due_at",
        "overdue_minutes",
        "overdue_level",
    }
    assert payload["overdue_level"] == 2
    assert payload["overdue_minutes"] == 1800
    assert payload["follow_up_due_at"].endswith("Z")


def test_only_assigned_and_contacting_are_scanned(db) -> None:
    """非 assigned/contacting 的线索即使逾期也不产生事件。"""
    rows = [
        make_lead(minutes_overdue=30, status="assigned"),
        make_lead(minutes_overdue=30, status="contacting"),
        make_lead(minutes_overdue=30, status="qualified"),
        make_lead(minutes_overdue=30, status="closed"),
        make_lead(minutes_overdue=30, status="new"),
    ]
    with db.session() as session:
        session.execute(Lead.__table__.insert(), rows)
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)

    assert stats.scanned == 2
    assert stats.events_total == 2
    with db.session() as session:
        assert _count_events(session) == 2


def test_not_due_yet_and_null_due_are_ignored(db) -> None:
    with db.session() as session:
        session.execute(
            Lead.__table__.insert(),
            [make_lead(minutes_overdue=-120), make_lead(minutes_overdue=None, due_at=None)],
        )
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.scanned == 0
    assert stats.events_total == 0


def test_soft_deleted_is_ignored(db) -> None:
    with db.session() as session:
        session.execute(
            Lead.__table__.insert(),
            [make_lead(minutes_overdue=30, deleted=True), make_lead(minutes_overdue=30)],
        )
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.scanned == 1
    assert stats.events_total == 1


def test_frozen_clock_boundary_at_24h(db) -> None:
    """冻结时钟：24h 差 1 分钟仍是 L1，整 24h 切到 L2。"""
    due = FROZEN_NOW - dt.timedelta(hours=24)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [make_lead(due_at=due)])
        before = scan_once(
            session,
            now=due + dt.timedelta(hours=24) - dt.timedelta(minutes=1),
            thresholds=THRESHOLDS,
        )
    assert before.events == {1: 1, 2: 0, 3: 0}

    with db.session() as session:
        session.execute(text("UPDATE crm_lead SET overdue_level_notified = NULL"))
        boundary = scan_once(session, now=due + dt.timedelta(hours=24), thresholds=THRESHOLDS)
    assert boundary.events == {1: 0, 2: 1, 3: 0}


def test_frozen_clock_boundary_at_72h(db) -> None:
    """冻结时钟：72h 差 1 分钟仍是 L2，整 72h 切到 L3。"""
    due = FROZEN_NOW - dt.timedelta(hours=72)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [make_lead(due_at=due)])
        before = scan_once(
            session,
            now=due + dt.timedelta(hours=72) - dt.timedelta(minutes=1),
            thresholds=THRESHOLDS,
        )
    assert before.events == {1: 0, 2: 1, 3: 0}

    with db.session() as session:
        session.execute(text("UPDATE crm_lead SET overdue_level_notified = NULL"))
        boundary = scan_once(session, now=due + dt.timedelta(hours=72), thresholds=THRESHOLDS)
    assert boundary.events == {1: 0, 2: 0, 3: 1}
