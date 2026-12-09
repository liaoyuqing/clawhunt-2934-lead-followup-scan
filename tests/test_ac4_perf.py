"""AC4：1 万条逾期线索，单次运行在 60 秒内完成，日志含处理条数与耗时。"""

from __future__ import annotations

import time

import pytest
from sqlalchemy import func, select

from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, bulk_insert, bulk_leads

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)
TOTAL = 10_000
BUDGET_MS = 60_000


@pytest.mark.slow
def test_ac4_ten_thousand_leads_under_60s(db) -> None:
    rows = bulk_leads(TOTAL, minutes_overdue=30)
    bulk_insert(db.engine, rows)

    started = time.perf_counter()
    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=500)
    elapsed_ms = int((time.perf_counter() - started) * 1000)

    assert stats.scanned == TOTAL, f"应扫到 {TOTAL} 条，实际 {stats.scanned}"
    assert stats.processed == TOTAL
    assert stats.event_total == TOTAL, f"应产生 {TOTAL} 条事件，实际 {stats.event_total}"
    assert stats.batches == TOTAL // 500
    assert elapsed_ms < BUDGET_MS, f"单次运行 {elapsed_ms}ms 超出 {BUDGET_MS}ms 预算"

    with db.session() as session:
        assert session.execute(
            select(func.count()).select_from(OutboxEvent)
        ).scalar_one() == TOTAL
        assert session.execute(
            select(func.count()).select_from(OutboxEvent).where(
                OutboxEvent.payload["overdue_level"].as_integer() == 1
            )
        ).scalar_one() == TOTAL

    print(f"AC4_PERF processed={stats.processed} events={stats.event_total} "
          f"batches={stats.batches} elapsed_ms={elapsed_ms}")


@pytest.mark.slow
def test_ac4_second_run_is_idempotent_on_ten_thousand(db) -> None:
    """1 万条再跑一次：不新增事件（全量去重），耗时同样在预算内。"""
    rows = bulk_leads(TOTAL, minutes_overdue=30)
    bulk_insert(db.engine, rows)

    with db.session() as session:
        first = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=500)
    assert first.event_total == TOTAL

    started = time.perf_counter()
    with db.session() as session:
        second = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS, batch_size=500)
    elapsed_ms = int((time.perf_counter() - started) * 1000)

    assert second.event_total == 0
    assert second.scanned == TOTAL
    assert elapsed_ms < BUDGET_MS, f"第二轮 {elapsed_ms}ms 超出预算"
    with db.session() as session:
        assert session.execute(
            select(func.count()).select_from(OutboxEvent)
        ).scalar_one() == TOTAL
