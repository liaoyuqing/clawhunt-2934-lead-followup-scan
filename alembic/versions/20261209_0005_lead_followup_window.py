"""本单迁移四：crm_lead 增加跟进时限窗口代数（follow_up_window / overdue_notified_window）

上一版去重用「记录的时限值与当前 follow_up_due_at 比较」判断新窗口，值比较有个漏报陷阱：
若时限被重置回一个与「上次发事件时」相同的值（值恰好重合），比较结果为相等，
会被误判成同一窗口，新窗口的 L1 就不发了。值比较无法区分「值没变」与「被重置回旧值」。

本迁移改为窗口代数：任何对 follow_up_due_at 的真实改动都由 BEFORE UPDATE 触发器把
follow_up_window + 1；去重判定比较代数（follow_up_window > overdue_notified_window），
即使新 due 恰好等于某个旧值，代数也不同，正确识别为新窗口。写同一个值（Old = New）
不触发 +1，仍是同一窗口，保留「同一窗口只发一次」的语义。

overdue_notified_due_at 保留为人类可读的审计列，不再作为去重依据。

Revision ID: 20261209_0005
Revises: 20261209_0004
Create Date: 2026-12-09
"""

from __future__ import annotations

import sqlalchemy as sa

from alembic import op

revision = "20261209_0005"
down_revision = "20261209_0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "crm_lead",
        sa.Column("follow_up_window", sa.BigInteger(), nullable=False, server_default="0"),
    )
    op.add_column(
        "crm_lead",
        sa.Column("overdue_notified_window", sa.BigInteger(), nullable=True),
    )
    # 触发器：只在 follow_up_due_at 真实变化（IS DISTINCT FROM）时把代数 +1。
    # 同一 UPDATE 里改 due 与别的列也会 +1；写同一个值（NEW = OLD）不会 +1。
    op.execute(
        """
        CREATE OR REPLACE FUNCTION crm_lead_bump_followup_window() RETURNS trigger AS $$
        BEGIN
          IF NEW.follow_up_due_at IS DISTINCT FROM OLD.follow_up_due_at THEN
            NEW.follow_up_window = OLD.follow_up_window + 1;
          END IF;
          RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_crm_lead_followup_window
          BEFORE UPDATE OF follow_up_due_at ON crm_lead
          FOR EACH ROW EXECUTE FUNCTION crm_lead_bump_followup_window();
        """
    )
    # 回填：已发过事件的行，其已发等级属于当前这一代窗口，代数记为 1（列默认 0，第一次改 due 后变 1）。
    # 这样上线后不会因为「代数为空」被当成新窗口重复发一次。
    op.execute(
        "UPDATE crm_lead SET overdue_notified_window = follow_up_window "
        "WHERE overdue_level_notified IS NOT NULL"
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_crm_lead_followup_window ON crm_lead")
    op.execute("DROP FUNCTION IF EXISTS crm_lead_bump_followup_window()")
    op.drop_column("crm_lead", "overdue_notified_window")
    op.drop_column("crm_lead", "follow_up_window")
