"""ORM 元数据入口。"""

from __future__ import annotations

from crm.models.base import Base
from crm.models.lead import Lead, LeadStatus
from crm.models.outbox import OutboxEvent

__all__ = ["Base", "Lead", "LeadStatus", "OutboxEvent"]
