"""本单迁移二：crm_outbox 通用事件发件箱

消费者按 (published_at, created_at) 取未投递事件，投递成功后回填 published_at。
平台若另行提供通用发件箱，只需把 crm/jobs/scan.py 的写入目标换成平台表，事件契约不变。

Revision ID: 20261209_0003
Revises: 20261209_0002
Create Date: 2026-12-09
"""

from __future__ import annotations

import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

from alembic import op

revision = "20261209_0003"
down_revision = "20261209_0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "crm_outbox",
        sa.Column(
            "id",
            postgresql.UUID(as_uuid=True),
            primary_key=True,
            server_default=sa.text("gen_random_uuid()"),
        ),
        sa.Column("org_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("event_type", sa.String(length=64), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False,
                  server_default=sa.text("now()")),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index("ix_crm_outbox_pending", "crm_outbox", ["published_at", "created_at"])
    op.create_index("ix_crm_outbox_type_created", "crm_outbox", ["event_type", "created_at"])


def downgrade() -> None:
    op.drop_index("ix_crm_outbox_type_created", table_name="crm_outbox")
    op.drop_index("ix_crm_outbox_pending", table_name="crm_outbox")
    op.drop_table("crm_outbox")
