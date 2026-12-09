"""在真实 PostgreSQL 16 上单独跑一遍 Alembic 迁移并导出结构证据。

产物 docs/checks/alembic-upgrade.log 与 docs/checks/schema-after.log。
连接串只从 CRM_DATABASE_URL 读。
"""

from __future__ import annotations

import os
import subprocess
import sys
import uuid
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateSchema, DropSchema

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "docs" / "checks"


def main() -> int:
    url = os.environ.get("CRM_DATABASE_URL", "").strip()
    if not url:
        print("缺少 CRM_DATABASE_URL", file=sys.stderr)
        return 2
    CHECKS.mkdir(parents=True, exist_ok=True)
    schema = f"ev_mig_{uuid.uuid4().hex[:8]}"
    admin = create_engine(url)
    lines: list[str] = []

    with admin.begin() as connection:
        connection.execute(CreateSchema(schema))
    try:
        env = dict(os.environ)
        env["CRM_DATABASE_URL"] = url
        env["CRM_DB_SCHEMA"] = schema
        env["PYTHONPATH"] = str(ROOT)
        env["ALEMBIC_CONFIG"] = str(ROOT / "alembic.ini")
        for command in (
            ["upgrade", "head"],
            ["current"],
            ["history"],
            ["downgrade", "base"],
            ["upgrade", "head"],
        ):
            result = subprocess.run(
                [sys.executable, "-m", "alembic", *command],
                cwd=str(ROOT), env=env, capture_output=True, text=True, encoding="utf-8",
            )
            lines.append(f"$ alembic {' '.join(command)}")
            lines.append(f"exit code: {result.returncode}")
            lines.append((result.stdout or "") + (result.stderr or ""))
            if result.returncode != 0:
                break
        (CHECKS / "alembic-upgrade.log").write_text(chr(10).join(lines), encoding="utf-8")

        engine = create_engine(url, connect_args={"options": f"-csearch_path={schema}"})
        with engine.connect() as connection:
            columns = connection.execute(
                text(
                    "select table_name, column_name, data_type, is_nullable "
                    "from information_schema.columns where table_schema=:s "
                    "and table_name in ('crm_lead','crm_outbox') order by table_name, ordinal_position"
                ),
                {"s": schema},
            ).all()
            indexes = connection.execute(
                text("select tablename, indexname from pg_indexes where schemaname=:s order by 1,2"),
                {"s": schema},
            ).all()
            constraints = connection.execute(
                text(
                    "select conrelid::regclass::text, conname, pg_get_constraintdef(oid) "
                    "from pg_constraint where connamespace = "
                    "(select oid from pg_namespace where nspname = :s) order by 1,2"
                ),
                {"s": schema},
            ).all()
            version = connection.execute(text("select version()")).scalar_one()
        engine.dispose()

        out = [f"server: {version}", f"schema: {schema}", "", "columns:"]
        out += [f"  {t}.{c} {d} null={n}" for t, c, d, n in columns]
        out.append("")
        out.append("indexes:")
        out += [f"  {t}.{i}" for t, i in indexes]
        out.append("")
        out.append("constraints:")
        out += [f"  {t} {n} :: {d}" for t, n, d in constraints]
        (CHECKS / "schema-after.log").write_text(chr(10).join(out), encoding="utf-8")
        print(chr(10).join(out[:6]))
    finally:
        with admin.begin() as connection:
            connection.execute(DropSchema(schema, cascade=True, if_exists=True))
        admin.dispose()
    return 0


if __name__ == "__main__":
    sys.exit(main())
