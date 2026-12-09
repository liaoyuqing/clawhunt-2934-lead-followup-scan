"""本单迁移三：crm_lead 新增 overdue_notified_due_at（该等级是在哪个跟进时限上发出的）

扫描任务用它与当前 follow_up_due_at 比较：不相等即说明跟进时限被顺延/重置过，
即使调用方没有清空 overdue_level_notified，也会被识别为「新窗口」并从 L1 重新计发，
避免旧等级（例如已发 L3）把新窗口的 L1 永久压制造成漏报。

迁移时对已有数据做回填：overdue_level_notified 非空的行，把 overdue_notified_due_at
置为当前 follow_up_due_at，保持「同一窗口内不重复发」的既有语义。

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
    op.add_column(
        "crm_lead",
        sa.Column("overdue_notified_due_at", sa.DateTime(timezone=True), nullable=True),
    )
    # 回填：已发过事件的行，记录它是在哪个时限上发出的，避免上线后被当成新窗口重复发一次。
    op.execute(
        "UPDATE crm_lead SET overdue_notified_due_at = follow_up_due_at "
        "WHERE overdue_level_notified IS NOT NULL AND follow_up_due_at IS NOT NULL"
    )


def downgrade() -> None:
    op.drop_column("crm_lead", "overdue_notified_due_at")
