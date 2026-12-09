"""本单迁移三：crm_outbox 增加幂等键 dedup_key（防崩溃重入重复发事件）

Redis 锁与条件 UPDATE 只能防并发，防不住「同一条线索的事件被重复写入」这类
跨事务重入（进程在提交边界前后退出、批重试、锁过期后第二个实例接管等）。
这里用库级唯一约束兜底：dedup_key = "<lead_id>:<level>:<due_at>"，
同一线索同一等级同一跟进时限只会有一行；部分唯一索引允许 dedup_key 为空的历史行。

Revision ID: 20261209_0004
Revises: 20261209_0003
Create Date: 2026-12-09
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "20261209_0004"
down_revision = "20261209_0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("crm_outbox", sa.Column("dedup_key", sa.String(length=200), nullable=True))
    op.create_index(
        "uq_crm_outbox_dedup",
        "crm_outbox",
        ["org_id", "dedup_key"],
        unique=True,
        postgresql_where=sa.text("dedup_key IS NOT NULL"),
    )


def downgrade() -> None:
    op.drop_index("uq_crm_outbox_dedup", table_name="crm_outbox")
    op.drop_column("crm_outbox", "dedup_key")
