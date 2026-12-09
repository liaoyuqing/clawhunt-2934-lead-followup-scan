"""本单迁移一：crm_lead 新增 overdue_level_notified（已发超时事件等级）

NULL = 本跟进时限内尚未发过事件；1/2/3 = 已发到 L1/L2/L3。
跟进时限被顺延或重置时由线索 service 置空（见 crm/leads/service.py）。

Revision ID: 20261209_0002
Revises: 20261209_0001
Create Date: 2026-12-09
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "20261209_0002"
down_revision = "20261209_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "crm_lead",
        sa.Column("overdue_level_notified", sa.SmallInteger(), nullable=True),
    )
    op.create_check_constraint(
        "ck_crm_lead_overdue_level_notified",
        "crm_lead",
        "overdue_level_notified IS NULL OR overdue_level_notified IN (1, 2, 3)",
    )
    # 扫描任务的主查询索引：状态白名单 + 未软删 + due 已过，按 (due, id) 排序分页。
    op.create_index(
        "ix_crm_lead_scan",
        "crm_lead",
        ["status", "follow_up_due_at", "id"],
        postgresql_where=sa.text("deleted_at IS NULL AND follow_up_due_at IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_crm_lead_scan", table_name="crm_lead")
    op.drop_constraint("ck_crm_lead_overdue_level_notified", "crm_lead", type_="check")
    op.drop_column("crm_lead", "overdue_level_notified")
