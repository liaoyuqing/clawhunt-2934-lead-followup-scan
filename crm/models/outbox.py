"""通用事件发件箱：本单新建表。"""

from __future__ import annotations

import datetime as dt
import uuid

from sqlalchemy import DateTime, Index, String, func, text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import UUID as PgUUID
from sqlalchemy.orm import Mapped, mapped_column

from crm.models.base import Base

# 事件类型常量与 crm.leads.overdue.EVENT_TYPE 必须一致（tests/test_ac1_levels.py 断言二者相等）。
EVENT_TYPE_LEAD_FOLLOWUP_OVERDUE = "crm.lead.followup_overdue"


class OutboxEvent(Base):
    __tablename__ = "crm_outbox"

    id: Mapped[uuid.UUID] = mapped_column(
        PgUUID(as_uuid=True), primary_key=True, server_default=text("gen_random_uuid()")
    )
    org_id: Mapped[uuid.UUID] = mapped_column(PgUUID(as_uuid=True), nullable=False)
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    # 消费者取走并投递成功后回填；NULL 表示待投递。
    published_at: Mapped[dt.datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    # 幂等键 "<lead_id>:<level>:<due_at>"：部分唯一索引 uq_crm_outbox_dedup
    # 保证同一线索同一等级同一跟进时限只有一行，崩溃重入时由 ON CONFLICT DO NOTHING 吞掉。
    dedup_key: Mapped[str | None] = mapped_column(String(200), nullable=True)

    __table_args__ = (
        Index("ix_crm_outbox_pending", "published_at", "created_at"),
        Index("ix_crm_outbox_type_created", "event_type", "created_at"),
        Index(
            "uq_crm_outbox_dedup",
            "org_id",
            "dedup_key",
            unique=True,
            postgresql_where=text("dedup_key IS NOT NULL"),
        ),
    )
