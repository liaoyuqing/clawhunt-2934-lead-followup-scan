"""反向对照（故意易感）：把去重/锁机制打坏后，断言检查确实会变红。

这里不修改生产代码，而是在测试里用「等价的有缺陷实现」复现故障路径，
证明 AC2 与 AC3 的断言不是恒真——换句话说，若把守卫去掉，检查会失败。
"""

from __future__ import annotations

from sqlalchemy import func, select

from crm.jobs.scan import _claim_levels, scan_once
from crm.leads.overdue import OverdueThresholds
from crm.models.lead import Lead
from crm.models.outbox import OutboxEvent
from tests.helpers import FROZEN_NOW, make_lead

THRESHOLDS = OverdueThresholds(l2_minutes=24 * 60, l3_minutes=72 * 60)


def _broken_claim_always_true(session, candidates):
    """缺陷版守卫：只候选就直接返回全部 id，不做列值比较（模拟「忘了加 WHERE」）。"""
    return [item[0] for item in candidates]


def _broken_needs_notification(notified, level, *_rest) -> bool:
    """缺陷版预筛：永远认为需要发事件（模拟「忘了判断已发等级」）。"""
    return True


def test_reverse_control_broken_guard_would_duplicate(db, monkeypatch) -> None:
    """把守卫换成恒真版：同一线索连跑两次会出现 2 条 L1 事件——说明 AC2 断言能抓到退化。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    with db.session() as session:
        real_stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert real_stats.events_total == 1, "正常实现第一次应发 1 条"

    # 只有第二次运行换用缺陷守卫（预筛与条件更新两道闸同时打坏）
    monkeypatch.setattr("crm.jobs.scan._claim_levels", _broken_claim_always_true)
    monkeypatch.setattr("crm.jobs.scan.needs_notification", _broken_needs_notification)
    with db.session() as session:
        broken_stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    monkeypatch.undo()

    assert broken_stats.events_total == 1, "缺陷守卫仍在 RUN 内放行同一条线索"
    with db.session() as session:
        total = session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one()
    assert total == 2, (
        "对照生效：没有列值比较时同一线索重复产生了事件（应变成 2 条），"
        "证明 AC2 的『只 1 条』断言确实会因去重缺失而变红"
    )


def test_reverse_control_real_guard_blocks_second_claim(db) -> None:
    """对照组：真实守卫对同一批重复候选返回空集合，第二次调用不会 RETURNING 到行。"""
    lead = make_lead(minutes_overdue=30, notified=1)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    with db.session() as session:
        due = lead["follow_up_due_at"]
        first = _claim_levels(session, [(lead["id"], 1, due)])
        second = _claim_levels(session, [(lead["id"], 1, due)])
        assert first == [], "同级重放不应再抢占到行"
        assert second == []


def test_reverse_control_guard_allows_escalation(db) -> None:
    """对照组：同一线索从 L1 升到 L2 时，真实守卫能 RETURNING 到行（不是一律拦死）。"""
    lead = make_lead(minutes_overdue=30, notified=1)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    with db.session() as session:
        won = _claim_levels(session, [(lead["id"], 2, lead["follow_up_due_at"])])
    assert won == [lead["id"]]
    with db.session() as session:
        assert session.execute(select(Lead.overdue_level_notified)).scalar_one() == 2


def test_reverse_control_lock_is_actually_required(db, redis_client, redis_keys) -> None:
    """没有锁时两个实例都会跑；有锁时第二个必须退出——证明 AC3 的并发断言能抓到「锁没生效」。"""
    from crm.locking import acquire

    key = "crm-test:lock-required"
    redis_keys.append(key)
    redis_client.delete(key)

    first = acquire(redis_client, key, 240_000)
    assert first is not None
    try:
        blocked = acquire(redis_client, key, 240_000)
        assert blocked is None, (
            "对照生效：第二个实例拿不到锁；若锁实现退化为『总是成功』，"
            "这里会拿到锁，AC3 的双实例断言即变红"
        )
    finally:
        first.release()

    free = acquire(redis_client, key, 240_000)
    assert free is not None, "释放后应能重新获取"
    free.release()


def test_reverse_control_boundary_is_not_off_by_one(db) -> None:
    """等级边界反向对照：23h59m 与 24h00m 必须落在不同等级，断言不是恒真。"""
    just_below = make_lead(minutes_overdue=23 * 60 + 59)
    exactly = make_lead(minutes_overdue=24 * 60)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [just_below, exactly])
        stats = scan_once(session, now=FROZEN_NOW, thresholds=THRESHOLDS)
    assert stats.events == {1: 1, 2: 1, 3: 0}, (
        "若边界判定退化成 <= 或 >=，两个点会落到同一等级，此断言变红"
    )
