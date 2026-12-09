"""线索表：本单新增 overdue_level_notified 记录已发等级。"""

from __future__ import annotations

import datetime as dt
import enum
import uuid

from sqlalchemy import CheckConstraint, DateTime, Index, SmallInteger, String, text
from sqlalchemy.dialects.postgresql import UUID as PgUUID
from sqlalchemy.orm import Mapped, mapped_column

from crm.models.base import Base, OrgScopedMixin


class LeadStatus(enum.StrEnum):
    NEW = "new"
    ASSIGNED = "assigned"
    CONTACTING = "contacting"
    QUALIFIED = "qualified"
    CLOSED = "closed"

    @classmethod
    def scanned(cls) -> tuple[str, ...]:
        """扫描任务只关心这两个状态。"""
        return (cls.ASSIGNED.value, cls.CONTACTING.value)


class Lead(Base, OrgScopedMixin):
    __tablename__ = "crm_lead"

    id: Mapped[uuid.UUID] = mapped_column(
        PgUUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    owner_user_id: Mapped[uuid.UUID | None] = mapped_column(PgUUID(as_uuid=True), nullable=True)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    follow_up_due_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # 已发超时事件的等级：NULL 表示本跟进时限内尚未发过；1/2/3 对应 L1/L2/L3。
    overdue_level_notified: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    # 上面那个等级是在哪个 follow_up_due_at 上发出的。与当前 due 不等即说明时限被改过，
    # 扫描任务据此判定「新窗口」，从 L1 重新计发（不依赖调用方记得清空）。
    overdue_notified_due_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    __table_args__ = (
        CheckConstraint(
            "overdue_level_notified IS NULL OR overdue_level_notified IN (1, 2, 3)",
            name="ck_crm_lead_overdue_level_notified",
        ),
        Index(
            "ix_crm_lead_scan",
            "status",
            "follow_up_due_at",
            "id",
            postgresql_where=text("deleted_at IS NULL AND follow_up_due_at IS NOT NULL"),
        ),
    )
