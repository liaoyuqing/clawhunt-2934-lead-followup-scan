"""线索 service：跟进时限被顺延或重置时，清空已发等级。

工单要求的去重机制是「线索表新增 overdue_level_notified 记录已发等级，跟进时限被顺延
或重置时由线索 service 清空该列」。本模块就是那个清空动作的唯一入口：

- `reschedule_follow_up` / `reset_follow_up`：顺延或重置跟进时限，**同时**把
  `overdue_level_notified` 置空，使新时限从 L1 重新计发。
- `reset_overdue_notified`：只清空去重列、不改时限（例如线索被重新分配给新负责人）。

清空必须在同一个事务里和改写 due 一起提交，否则中间态会让扫描任务看到
「due 已经变了、等级列还留着旧值」。清空后新时限从 L1 重新计发；即便重置回的
时限与上一段完全同值，也等价于一段新窗口（清空即新窗口语义）。

「恰好一次」不由本模块负责：扫描侧把「推进 overdue_level_notified」与「写事件」
放在同一个 session.commit() 里，中途崩溃整体回滚，重跑只写一条（见 crm/jobs/scan.py）。
"""

from __future__ import annotations

import datetime as dt
import uuid

from sqlalchemy import update
from sqlalchemy.orm import Session

from crm.models.lead import Lead

CLEARED: dict[str, object] = {"overdue_level_notified": None}


def reset_overdue_notified(session: Session, lead_ids: list[uuid.UUID]) -> int:
    """把指定线索的已发等级清空（不改跟进时限），返回受影响行数。调用方负责提交。"""
    if not lead_ids:
        return 0
    stmt = update(Lead).where(Lead.id.in_(lead_ids)).values(**CLEARED)
    return int(session.execute(stmt).rowcount or 0)


def reschedule_follow_up(
    session: Session, lead_ids: list[uuid.UUID], new_due_at: dt.datetime
) -> int:
    """顺延跟进时限：改写 follow_up_due_at 并清空已发等级（同一 UPDATE 内完成）。

    这是「跟进时限被顺延」的主路径，调用方不要自己写 UPDATE crm_lead 改 due。
    """
    if not lead_ids:
        return 0
    if new_due_at.tzinfo is None:
        raise ValueError("new_due_at 必须带时区")
    values: dict[str, object] = {**CLEARED, "follow_up_due_at": new_due_at}
    stmt = update(Lead).where(Lead.id.in_(lead_ids)).values(**values)
    return int(session.execute(stmt).rowcount or 0)


def reset_follow_up(session: Session, lead_ids: list[uuid.UUID]) -> int:
    """重置跟进状态：把跟进时限与已发等级一起置空（线索回到「待首次跟进」）。"""
    if not lead_ids:
        return 0
    values: dict[str, object] = {**CLEARED, "follow_up_due_at": None}
    stmt = update(Lead).where(Lead.id.in_(lead_ids)).values(**values)
    return int(session.execute(stmt).rowcount or 0)
