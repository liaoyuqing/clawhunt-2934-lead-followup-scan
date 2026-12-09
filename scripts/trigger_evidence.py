"""触发器语义证据：在真实 PostgreSQL 16 上验证迁移 0005 的窗口代数行为。

建一个临时 schema、跑完整 Alembic 迁移，然后直接发 SQL 观察 follow_up_window：
  1) 原值回写（值不变）        -> 代数不变（仍是同一窗口）
  2) 改成另一个 due（值变化）  -> 代数 +1（新窗口）
  3) 再重置回最初那个值        -> 代数再 +1（仍是新窗口，值比较会误判为同窗口）

用法：python scripts/trigger_evidence.py   （输出同时写入 docs/checks/trigger-window.log）
"""

from __future__ import annotations

import datetime as dt
import os
import sys
import uuid
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parents[1]
LOG = ROOT / "docs" / "checks" / "trigger-window.log"


def dsn() -> str:
    url = (os.environ.get("CRM_TEST_DATABASE_URL") or "").strip()
    if not url:
        print("缺少 CRM_TEST_DATABASE_URL", file=sys.stderr)
        raise SystemExit(2)
    return url.replace("postgresql+psycopg://", "postgresql://")


def main() -> int:
    out: list[str] = []

    def say(text: str) -> None:
        print(text)
        out.append(text)

    schema = "t_trg_" + uuid.uuid4().hex[:8]
    with psycopg.connect(dsn(), connect_timeout=60) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
        conn.commit()
        previous = os.environ.get("CRM_DB_SCHEMA")
        os.environ["CRM_DB_SCHEMA"] = schema
        os.environ["CRM_DATABASE_URL"] = os.environ["CRM_TEST_DATABASE_URL"]
        try:
            from alembic.config import Config

            from alembic import command

            config = Config(str(ROOT / "alembic.ini"))
            config.set_main_option("script_location", str(ROOT / "alembic"))
            command.upgrade(config, "head")
        finally:
            if previous is None:
                os.environ.pop("CRM_DB_SCHEMA", None)
            else:
                os.environ["CRM_DB_SCHEMA"] = previous

        conn.execute(f"SET search_path TO {schema}")
        lead_id = uuid.uuid4()
        due = dt.datetime(2026, 12, 9, 11, 30, tzinfo=dt.UTC)
        conn.execute(
            "INSERT INTO crm_lead (id, org_id, status, follow_up_due_at) VALUES (%s, %s, %s, %s)",
            (lead_id, uuid.uuid4(), "assigned", due),
        )

        def window() -> int:
            row = conn.execute(
                "SELECT follow_up_window FROM crm_lead WHERE id = %s", (lead_id,)
            ).fetchone()
            return int(row[0])

        say(f"schema              = {schema}")
        say(f"insert              -> window={window()}")
        conn.execute(
            "UPDATE crm_lead SET follow_up_due_at = follow_up_due_at WHERE id = %s", (lead_id,)
        )
        say(f"echo same value     -> window={window()}  (期望 0：值没变不算新窗口)")
        conn.execute(
            "UPDATE crm_lead SET follow_up_due_at = %s WHERE id = %s",
            (due + dt.timedelta(hours=5), lead_id),
        )
        say(f"change to other due -> window={window()}  (期望 1：新窗口)")
        conn.execute(
            "UPDATE crm_lead SET follow_up_due_at = %s WHERE id = %s", (due, lead_id)
        )
        say(f"reset back to {due.isoformat()} -> window={window()}  (期望 2：值比较会误判同窗口)")

        columns = conn.execute(
            "SELECT column_name, data_type FROM information_schema.columns"
            " WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position",
            (schema, "crm_lead"),
        ).fetchall()
        say(
            "window columns      = "
            + ", ".join(f"{name}:{kind}" for name, kind in columns if "window" in name)
        )
        triggers = conn.execute(
            "SELECT tgname FROM pg_trigger WHERE tgname = %s", ("trg_crm_lead_followup_window",)
        ).fetchall()
        say("trigger             = " + (triggers[0][0] if triggers else "MISSING"))

        conn.execute(f"DROP SCHEMA {schema} CASCADE")
        conn.commit()

    LOG.parent.mkdir(parents=True, exist_ok=True)
    LOG.write_text("\n".join(out) + "\n", encoding="utf-8")
    print("written docs/checks/trigger-window.log")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
