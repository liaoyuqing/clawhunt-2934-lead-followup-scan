"""线索 service：跟进时限顺延 / 重置时清空已发等级。

约定：只要一条线索的 follow_up_due_at 被改写（顺延、重新分配、状态回到新线索），
就必须把 overdue_level_notified 置空，使新的跟进时限重新从 L1 开始计发事件。
本函数是该约定的唯一入口，其它模块改 due 时间时应调用它而不是直接写列。
"""

from __future__ import annotations

import datetime as dt
import uuid

from sqlalchemy import update
from sqlalchemy.orm import Session

from crm.models.lead import Lead


def reset_overdue_notified(
    session: Session,
    lead_ids: list[uuid.UUID],
    new_due_at: dt.datetime | None = None,
) -> int:
    """把指定线索的 overdue_level_notified 清空（可选同时改写 follow_up_due_at）。

    返回受影响行数。调用方负责提交事务。
    """
    if not lead_ids:
        return 0
    values: dict[str, object] = {"overdue_level_notified": None}
    if new_due_at is not None:
        if new_due_at.tzinfo is None:
            raise ValueError("new_due_at 必须带时区")
        values["follow_up_due_at"] = new_due_at
    stmt = update(Lead).where(Lead.id.in_(lead_ids)).values(**values)
    result = session.execute(stmt)
    return int(result.rowcount or 0)
