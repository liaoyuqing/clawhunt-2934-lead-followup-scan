"""线索 service：跟进时限顺延 / 重置时清空已发等级。

约定：只要一条线索的 follow_up_due_at 被改写（顺延、重新分配、状态回到新线索），
就应调用本函数把三个去重列一起置空，使新的跟进时限重新从 L1 开始计发事件。

注意扫描任务并不依赖调用方记得调用：改 due 会触发 trg_crm_lead_followup_window
把 follow_up_window +1，扫描任务比较窗口代数就知道进了新窗口，从 L1 重新计发；
即使新 due 恰好等于某个旧值也不会漏报。本函数是给人用的显式入口（可同时改写
due 时间），漏调也不会导致漏报。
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
    """把指定线索的已发等级清空（可选同时改写 follow_up_due_at）。

    返回受影响行数。调用方负责提交事务。
    """
    if not lead_ids:
        return 0
    # 三个去重列一起清空：等级归零、已发代数归零、审计时限归零，下一轮从 L1 重新计发。
    values: dict[str, object] = {
        "overdue_level_notified": None,
        "overdue_notified_window": None,
        "overdue_notified_due_at": None,
    }
    if new_due_at is not None:
        if new_due_at.tzinfo is None:
            raise ValueError("new_due_at 必须带时区")
        values["follow_up_due_at"] = new_due_at
    stmt = update(Lead).where(Lead.id.in_(lead_ids)).values(**values)
    result = session.execute(stmt)
    return int(result.rowcount or 0)
