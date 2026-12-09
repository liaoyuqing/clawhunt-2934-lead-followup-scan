"""入口与结构化日志：真实 Redis + 真实 PostgreSQL，跑的就是 python -m 的那条代码路径。"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import func, select

from crm.config import ConfigError, Settings, load_settings
from crm.jobs.lead_followup_scan import build_summary, run
from crm.jobs.scan import ScanStats
from crm.leads.overdue import OverdueThresholds
from crm.locking import acquire
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

ROOT = Path(__file__).resolve().parents[1]
LOCK_KEY = "crm:lock:lead_followup_scan"


def _settings(scoped_url: str, redis_url: str, **overrides) -> Settings:
    base = {
        "database_url": scoped_url,
        "redis_url": redis_url,
        "l2_hours": 24,
        "l3_hours": 72,
        "batch_size": 500,
        "lock_ttl_seconds": 240,
        "lock_key": LOCK_KEY,
    }
    base.update(overrides)
    return Settings(**base)


def test_run_completes_and_releases_lock(db, scoped_url, redis_url, redis_client, redis_keys) -> None:
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [make_lead(minutes_overdue=30)])

    assert run(_settings(scoped_url, redis_url), now=FROZEN_NOW) == 0
    assert redis_client.get(LOCK_KEY) is None, "任务结束应释放锁"
    with db.session() as session:
        assert session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one() == 1


def test_run_skips_when_lock_held(db, scoped_url, redis_url, redis_client, redis_keys) -> None:
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [make_lead(minutes_overdue=30)])

    holder = acquire(redis_client, LOCK_KEY, 240_000)
    assert holder is not None
    try:
        assert run(_settings(scoped_url, redis_url), now=FROZEN_NOW) == 0, "拿不到锁时应退出码 0"
        with db.session() as session:
            assert session.execute(
                select(func.count()).select_from(OutboxEvent)
            ).scalar_one() == 0, "被锁挡下时不应写任何事件"
    finally:
        holder.release()


def test_summary_shape() -> None:
    stats = ScanStats(scanned=3, processed=3, batches=1)
    stats.add_event(1)
    summary = build_summary(stats, 12, "completed", OverdueThresholds(1440, 4320))
    assert summary["processed"] == 3
    assert summary["events"] == {"L1": 1, "L2": 0, "L3": 0}
    assert summary["elapsed_ms"] == 12
    assert summary["thresholds"] == {"l2_minutes": 1440, "l3_minutes": 4320}
    json.dumps(summary, ensure_ascii=False)


def test_config_reads_env(monkeypatch, database_url, redis_url) -> None:
    monkeypatch.setenv("CRM_DATABASE_URL", database_url)
    monkeypatch.setenv("CRM_REDIS_URL", redis_url)
    monkeypatch.setenv("CRM_LEAD_OVERDUE_L2_HOURS", "12")
    monkeypatch.setenv("CRM_LEAD_OVERDUE_L3_HOURS", "48")
    monkeypatch.delenv("CRM_SCAN_BATCH_SIZE", raising=False)
    settings = load_settings()
    assert settings.l2_minutes == 720
    assert settings.l3_minutes == 2880
    assert settings.batch_size == 500
    assert settings.lock_ttl_ms == 240_000


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("CRM_LEAD_OVERDUE_L2_HOURS", "0"),
        ("CRM_LEAD_OVERDUE_L2_HOURS", "-3"),
        ("CRM_LEAD_OVERDUE_L2_HOURS", "abc"),
        ("CRM_SCAN_BATCH_SIZE", "0"),
        ("CRM_SCAN_LOCK_TTL_SECONDS", "10"),
    ],
)
def test_config_rejects_invalid(monkeypatch, database_url, redis_url, name, value) -> None:
    monkeypatch.setenv("CRM_DATABASE_URL", database_url)
    monkeypatch.setenv("CRM_REDIS_URL", redis_url)
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigError):
        load_settings()


def test_config_requires_l3_greater_than_l2(monkeypatch, database_url, redis_url) -> None:
    monkeypatch.setenv("CRM_DATABASE_URL", database_url)
    monkeypatch.setenv("CRM_REDIS_URL", redis_url)
    monkeypatch.setenv("CRM_LEAD_OVERDUE_L2_HOURS", "72")
    monkeypatch.setenv("CRM_LEAD_OVERDUE_L3_HOURS", "24")
    with pytest.raises(ConfigError):
        load_settings()


def test_module_entry_exits_2_without_env() -> None:
    """缺少必填环境变量时模块入口以退出码 2 失败，不静默通过。"""
    env = {
        "PATH": os.environ.get("PATH", ""),
        "SYSTEMROOT": os.environ.get("SYSTEMROOT", ""),
        "PYTHONPATH": str(ROOT),
        "PYTHONUTF8": "1",
        "PYTHONIOENCODING": "utf-8",
    }
    result = subprocess.run(
        [sys.executable, "-m", "crm.jobs.lead_followup_scan"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=120,
    )
    assert result.returncode == 2, result.stderr
    assert "config_invalid" in result.stderr


def test_module_entry_runs_real_job(db, scoped_url, redis_url, redis_client, redis_keys) -> None:
    """真跑 python -m：stdout 只有一行 JSON，含 processed 与 elapsed_ms。"""
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [make_lead(minutes_overdue=30)])

    env = dict(os.environ)
    env["CRM_DATABASE_URL"] = scoped_url
    env["CRM_REDIS_URL"] = redis_url
    env["CRM_SCAN_LOCK_KEY"] = LOCK_KEY
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    result = subprocess.run(
        [sys.executable, "-m", "crm.jobs.lead_followup_scan"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=180,
    )
    assert result.returncode == 0, result.stderr
    lines = [line for line in result.stdout.strip().splitlines() if line.strip()]
    assert len(lines) == 1, f"stdout 应只有一行 JSON，实际 {lines}"
    summary = json.loads(lines[0])
    assert summary["outcome"] == "completed"
    assert summary["processed"] == 1
    assert isinstance(summary["elapsed_ms"], int)
    assert set(summary["events"]) == {"L1", "L2", "L3"}
