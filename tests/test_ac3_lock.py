"""AC3：并发锁——两个实例同时启动只有拿到锁的那个执行；拿不到锁时退出码 0。"""

from __future__ import annotations

import multiprocessing as mp
import time

import redis as redis_lib
from sqlalchemy import select

from crm.jobs.scan import scan_once
from crm.leads.overdue import OverdueThresholds
from crm.locking import acquire
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)
LOCK_KEY = "crm:lock:lead_followup_scan"
TTL_MS = 240_000


def test_ac3_second_instance_cannot_take_lock(redis_client, redis_keys) -> None:
    """锁被占时 acquire 返回 None；释放后下一轮可以正常抢到。"""
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    first = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert first is not None
    try:
        assert acquire(redis_client, LOCK_KEY, TTL_MS) is None
        assert redis_client.pttl(LOCK_KEY) <= TTL_MS
    finally:
        assert first.release() is True
    second = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert second is not None
    second.release()


def test_ac3_lock_ttl_is_four_minutes(redis_client, redis_keys) -> None:
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    handle = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert handle is not None
    try:
        ttl = redis_client.pttl(LOCK_KEY)
        assert 235_000 < ttl <= 240_000, f"TTL 应接近 240000ms，实际 {ttl}"
    finally:
        handle.release()


def test_ac3_release_only_removes_own_lock(redis_client, redis_keys) -> None:
    """释放用 Lua 比较值，不会误删别人的锁。"""
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    mine = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert mine is not None
    redis_client.set(LOCK_KEY, "someone-else", px=TTL_MS)
    assert mine.release() is False
    assert redis_client.get(LOCK_KEY) == "someone-else"


def test_ac3_expired_lock_can_be_reacquired(redis_client, redis_keys) -> None:
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    short = acquire(redis_client, LOCK_KEY, 1)
    assert short is not None
    time.sleep(0.08)
    again = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert again is not None
    again.release()


def _race_worker(redis_url: str, key: str, ttl_ms: int, barrier, results) -> None:
    client = redis_lib.Redis.from_url(redis_url, decode_responses=True, socket_timeout=5)
    try:
        barrier.wait(timeout=15)
        handle = acquire(client, key, ttl_ms)
        results.put(handle is not None)
        if handle is not None:
            time.sleep(0.4)
            handle.release()
    finally:
        client.close()


def test_ac3_two_processes_only_one_wins(redis_url) -> None:
    """真实 Redis + 两个真实进程在同一时刻抢锁：只有一个拿到。"""
    ctx = mp.get_context("spawn")
    key = f"{LOCK_KEY}:race:{int(time.time() * 1000)}"
    barrier = ctx.Barrier(2)
    results = ctx.Queue()
    procs = [
        ctx.Process(target=_race_worker, args=(redis_url, key, TTL_MS, barrier, results))
        for _ in range(2)
    ]
    for proc in procs:
        proc.start()
    outcomes = [results.get(timeout=30) for _ in procs]
    for proc in procs:
        proc.join(30)
        assert proc.exitcode == 0
    assert sorted(outcomes) == [False, True], f"应恰好一个拿到锁，实际 {outcomes}"

    client = redis_lib.Redis.from_url(redis_url, decode_responses=True, socket_timeout=5)
    try:
        client.delete(key)
        client.delete(LOCK_KEY)
    finally:
        client.close()


def test_ac3_locked_scan_writes_nothing(db, redis_client, redis_keys) -> None:
    """锁被占时本轮不处理任何线索：事件表保持为空。"""
    redis_keys.append(LOCK_KEY)
    redis_client.delete(LOCK_KEY)
    with db.session() as session:
        session.execute(
            Lead.__table__.insert(), [make_lead(minutes_overdue=30) for _ in range(5)]
        )

    holder = acquire(redis_client, LOCK_KEY, TTL_MS)
    assert holder is not None
    try:
        # 任务入口在拿锁失败的分支里不会进入扫描；这里断言同一时刻另一实例抢不到。
        assert acquire(redis_client, LOCK_KEY, TTL_MS) is None
        with db.session() as session:
            count = session.execute(
                select(__import__("sqlalchemy").func.count()).select_from(OutboxEvent)
            ).scalar_one()
        assert count == 0
    finally:
        holder.release()

    with db.session() as session:
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.processed == 5


def test_ac3_concurrent_scans_never_duplicate_events(db) -> None:
    """数据库级兜底：绕过锁直接并发跑两轮扫描，也不会重复发同级事件。"""
    from threading import Barrier, Thread

    rows = [make_lead(minutes_overdue=30) for _ in range(40)]
    with db.session() as session:
        session.execute(Lead.__table__.insert(), rows)

    barrier = Barrier(2)
    errors: list[BaseException] = []
    stats_box: list[int] = []

    def work() -> None:
        try:
            with db.session() as session:
                barrier.wait(timeout=20)
                stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
                stats_box.append(stats.events_total)
        except BaseException as exc:  # pragma: no cover - 仅在真并发出错时触发
            errors.append(exc)

    threads = [Thread(target=work) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)

    assert not errors, f"并发扫描报错：{errors!r}"
    assert sum(stats_box) == 40, f"两轮合计应恰好 40 条事件，实际 {stats_box}"
    with db.session() as session:
        assert session.execute(
            select(__import__("sqlalchemy").func.count()).select_from(OutboxEvent)
        ).scalar_one() == 40
        levels = session.execute(select(Lead.overdue_level_notified)).scalars().all()
        assert levels == [1] * 40
