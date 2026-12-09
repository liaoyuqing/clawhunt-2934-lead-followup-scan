"""线索跟进超时扫描任务入口：python -m crm.jobs.lead_followup_scan。

职责：
1. 抢占 Redis 锁 crm:lock:lead_followup_scan（TTL 4 分钟，SET NX PX）；
   拿不到就记一行日志并以退出码 0 结束（不报错，避免调度器误判失败）。
2. 按 (follow_up_due_at, id) 游标分批（每批 500 条）扫描 assigned / contacting 且已逾期的线索。
3. 分级判定后，在**同一事务**里推进 overdue_level_notified 并写入 crm_outbox 事件。
4. 结束输出一行 JSON：processed、events（L1/L2/L3）、scanned、elapsed_ms、skipped。

通知的实际发送由消费发件箱的其它模块负责，本任务只产生事件。
调度配置（每 5 分钟一次）不在本进程内，由部署方调度器提供。
"""

from __future__ import annotations

import datetime as dt
import signal
import sys
import time
from typing import Any

from crm.config import ConfigError, Settings, load_settings
from crm.db import make_engine, make_session_factory
from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.locking import acquire, make_client
from crm.logging_setup import configure, emit_summary

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_CONFIG = 2


class _Terminated(Exception):
    """收到 SIGTERM：本轮中断，已提交的批保留。"""


def _install_signal_handlers() -> None:
    def _handle(signum: int, _frame: object) -> None:
        raise _Terminated(f"收到信号 {signum}")

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _handle)
        except (ValueError, OSError):
            # 非主线程或平台不支持时忽略，不影响主流程。
            pass


def build_summary(
    stats: Any,
    elapsed_ms: int,
    outcome: str,
    thresholds: OverdueThresholds,
) -> dict[str, Any]:
    return {
        "event": "crm.lead.followup_scan",
        "outcome": outcome,
        "processed": stats.processed,
        "scanned": stats.scanned,
        "batches": stats.batches,
        "events": {
            "L1": stats.events.get(1, 0),
            "L2": stats.events.get(2, 0),
            "L3": stats.events.get(3, 0),
        },
        "events_total": stats.event_total,
        "skipped": stats.processed - stats.event_total,
        "elapsed_ms": elapsed_ms,
        "thresholds": {
            "l2_minutes": thresholds.l2_minutes,
            "l3_minutes": thresholds.l3_minutes,
        },
    }


def run(settings: Settings, now: dt.datetime | None = None) -> int:
    logger = configure()
    started = time.perf_counter()
    thresholds = OverdueThresholds(settings.l2_minutes, settings.l3_minutes)
    current = now or dt.datetime.now(dt.UTC)

    client = make_client(settings.redis_url)
    try:
        client.ping()
    except Exception as exc:  # pragma: no cover - 连接失败属于环境问题
        logger.error("redis_unavailable %s", exc)
        return EXIT_FAILED

    lock = acquire(client, settings.lock_key, settings.lock_ttl_ms)
    if lock is None:
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        logger.info(
            "skip_locked key=%s ttl_ms=%s elapsed_ms=%s",
            settings.lock_key,
            settings.lock_ttl_ms,
            elapsed_ms,
        )
        emit_summary(
            logger,
            {
                "event": "crm.lead.followup_scan",
                "outcome": "locked",
                "processed": 0,
                "scanned": 0,
                "batches": 0,
                "events": {"L1": 0, "L2": 0, "L3": 0},
                "events_total": 0,
                "skipped": 0,
                "elapsed_ms": elapsed_ms,
                "lock_key": settings.lock_key,
            },
        )
        return EXIT_OK

    engine = make_engine(settings)
    session_factory = make_session_factory(engine)
    try:
        with session_factory() as session:
            stats = scan_once(
                session, now=current, thresholds=thresholds, batch_size=settings.batch_size
            )
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        emit_summary(logger, build_summary(stats, elapsed_ms, "completed", thresholds))
        return EXIT_OK
    except _Terminated as exc:
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        logger.warning("terminated %s elapsed_ms=%s", exc, elapsed_ms)
        return EXIT_OK
    except Exception as exc:
        elapsed_ms = int((time.perf_counter() - started) * 1000)
        logger.exception("scan_failed %s elapsed_ms=%s", exc, elapsed_ms)
        emit_summary(
            logger,
            {
                "event": "crm.lead.followup_scan",
                "outcome": "failed",
                "error": type(exc).__name__,
                "elapsed_ms": elapsed_ms,
            },
        )
        return EXIT_FAILED
    finally:
        engine.dispose()
        lock.release()


def main(argv: list[str] | None = None) -> int:
    _install_signal_handlers()
    logger = configure()
    try:
        settings = load_settings()
    except ConfigError as exc:
        logger.error("config_invalid %s", exc)
        return EXIT_CONFIG
    return run(settings)


if __name__ == "__main__":
    sys.exit(main())
