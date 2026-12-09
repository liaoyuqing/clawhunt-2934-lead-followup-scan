"""造数工具：只用虚构数据，不出现任何真实企业或个人信息。"""

from __future__ import annotations

import datetime as dt
import time
import uuid
from collections.abc import Callable
from typing import TypeVar

from sqlalchemy import Connection
from sqlalchemy.exc import OperationalError

from crm.models.lead import Lead

T = TypeVar("T")

ORG = uuid.UUID("11111111-1111-4111-8111-111111111111")
OWNER = uuid.UUID("22222222-2222-4222-8222-222222222222")
FROZEN_NOW = dt.datetime(2026, 12, 9, 12, 0, tzinfo=dt.UTC)


def make_lead(
    *,
    minutes_overdue: int | None = 30,
    status: str = "assigned",
    lead_id: uuid.UUID | None = None,
    notified: int | None = None,
    notified_due_at: dt.datetime | None = None,
    due_at: dt.datetime | None = None,
    deleted: bool = False,
    follow_up_window: int = 0,
    notified_window: int | None = None,
) -> dict[str, object]:
    if due_at is None and minutes_overdue is not None:
        due_at = FROZEN_NOW - dt.timedelta(minutes=minutes_overdue)
    # notified 预置为「已在本窗口发过」：notified_due_at 默认与 due 相同、
    # 已发代数默认等于当前代数，与迁移 0005 的回填语义一致。
    if notified is not None and notified_due_at is None:
        notified_due_at = due_at
    if notified is not None and notified_window is None:
        notified_window = follow_up_window
    return {
        "id": lead_id or uuid.uuid4(),
        "org_id": ORG,
        "site_id": None,
        "owner_user_id": OWNER,
        "status": status,
        "follow_up_due_at": due_at,
        "overdue_level_notified": notified,
        "follow_up_window": follow_up_window,
        "overdue_notified_window": notified_window,
        "overdue_notified_due_at": notified_due_at,
        "created_at": FROZEN_NOW - dt.timedelta(days=7),
        "updated_at": FROZEN_NOW - dt.timedelta(days=7),
        "deleted_at": FROZEN_NOW if deleted else None,
    }


def retry_net(call: Callable[[], T], attempts: int = 5, base: float = 3.0) -> T:
    """测试库在公网上，连接偶尔超时：对幂等的大批量写入做退避重试。"""
    last: Exception | None = None
    for index in range(attempts):
        try:
            return call()
        except OperationalError as exc:
            last = exc
            if index == attempts - 1:
                break
            time.sleep(base * (index + 1))
    raise last  # type: ignore[misc]


def insert_leads(connection: Connection, rows: list[dict[str, object]]) -> None:
    if not rows:
        return
    connection.execute(Lead.__table__.insert(), rows)


def bulk_insert(engine, rows: list[dict[str, object]]) -> None:
    """一次性灌入大量线索；建连与写入都带重试。"""

    def _run() -> None:
        with engine.begin() as connection:
            connection.execute(Lead.__table__.insert(), rows)

    retry_net(_run)


def bulk_leads(count: int, *, minutes_overdue: int = 30, status: str = "assigned",
               unique_due: bool = True) -> list[dict[str, object]]:
    """造 count 条线索；unique_due=True 时每条 due 时间错开 1 秒，避免同值游标歧义。"""
    now = FROZEN_NOW
    rows: list[dict[str, object]] = []
    for index in range(count):
        offset = minutes_overdue + (index if unique_due else 0) / 60.0
        rows.append(
            make_lead(minutes_overdue=None, due_at=now - dt.timedelta(minutes=offset),
                      status=status)
        )
    return rows
