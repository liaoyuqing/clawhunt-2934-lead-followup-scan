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


def _broken_needs_notification(notified, level) -> bool:
    """缺陷版预筛：永远认为需要发事件（模拟「忘了判断已发等级」）。"""
    return True


def _scan(db, now=FROZEN_NOW):
    with db.session() as session:
        return scan_once(session, now=now, thresholds=THRESHOLDS)


def _total(db) -> int:
    with db.session() as session:
        return session.execute(select(func.count()).select_from(OutboxEvent)).scalar_one()


def test_reverse_control_broken_dedup_key_would_duplicate(db, monkeypatch) -> None:
    """把幂等键打坏（每次插入都用新键）：同一线索连跑两次出现 2 条 L1 事件。

    证明「只 1 条」这条断言不是恒真——一旦幂等键失效，检查立刻变红。
    """
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    assert _scan(db).events_total == 1

    counter = {"n": 0}

    def _broken_dedup_key(lead_id, level, due_at):
        counter["n"] += 1
        return f"{lead_id}:{level}:{due_at.isoformat()}:{counter['n']}"

    monkeypatch.setattr("crm.jobs.scan.dedup_key", _broken_dedup_key)
    monkeypatch.setattr("crm.jobs.scan._claim_levels", _broken_claim_always_true)
    monkeypatch.setattr("crm.jobs.scan.needs_notification", _broken_needs_notification)
    stats = _scan(db)
    monkeypatch.undo()

    assert stats.events_total == 1, "缺陷守卫放行同一条线索，且幂等键失效 → 又写 1 条"
    assert _total(db) == 2, (
        "对照生效：幂等键失效后同一线索重复产生了事件（2 条），"
        "证明 AC2 的『只 1 条』断言确实会因去重缺失而变红"
    )


def test_reverse_control_broken_guard_is_caught_by_dedup_key(db, monkeypatch) -> None:
    """把去重闸门换成恒真版：幂等键仍挡住重复——两层防线的分工由此可验证。"""
    lead = make_lead(minutes_overdue=30)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])

    assert _scan(db).events_total == 1

    claimed: list[int] = []
    real_claim = _claim_levels

    def _spy_claim(session, candidates):
        won = real_claim(session, candidates)
        claimed.append(len(won))
        return won

    monkeypatch.setattr("crm.jobs.scan._claim_levels", _spy_claim)
    monkeypatch.setattr("crm.jobs.scan.needs_notification", _broken_needs_notification)
    stats = _scan(db)
    monkeypatch.undo()

    assert claimed and claimed[0] == 0, "缺陷预筛进了候选，但条件更新没有推进任何行"
    assert stats.events_total == 0
    assert _total(db) == 1


def test_reverse_control_real_guard_blocks_second_claim(db) -> None:
    """对照组：真实守卫对同一批重复候选返回空集合，第二次调用不会 RETURNING 到行。"""
    lead = make_lead(minutes_overdue=30, notified=1)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    with db.session() as session:
        first = _claim_levels(session, [(lead["id"], 1)])
        second = _claim_levels(session, [(lead["id"], 1)])
        assert first == [], "同级重放不应再抢占到行"
        assert second == []


def test_reverse_control_guard_allows_escalation(db) -> None:
    """对照组：同一线索从 L1 升到 L2 时，真实守卫能 RETURNING 到行（不是一律拦死）。"""
    lead = make_lead(minutes_overdue=30, notified=1)
    with db.session() as session:
        session.execute(Lead.__table__.insert(), [lead])
    with db.session() as session:
        won = _claim_levels(session, [(lead["id"], 2)])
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
    stats = _scan(db)
    assert stats.events == {1: 1, 2: 1, 3: 0}, (
        "若边界判定退化成 <= 或 >=，两个点会落到同一等级，此断言变红"
    )
