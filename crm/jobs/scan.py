"""扫描核心：按 (follow_up_due_at, id) 游标分批，分级并在同一事务写事件与去重列。"""

from __future__ import annotations

import datetime as dt
import uuid
from dataclasses import dataclass, field

from sqlalchemy import SmallInteger, and_, column, func, or_, select, update, values
from sqlalchemy.dialects.postgresql import UUID as PgUUID
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from crm.leads.overdue import (
    EVENT_TYPE,
    LEVEL_L1,
    LEVEL_L2,
    LEVEL_L3,
    OverdueThresholds,
    build_payload,
    overdue_level,
    overdue_minutes,
)
from crm.models.lead import Lead, LeadStatus
from crm.models.outbox import OutboxEvent

DEFAULT_BATCH_SIZE = 500

# VALUES 派生表的列必须保持无 label：给 column() 加 label() 会让 SQLAlchemy 在
# UPDATE ... FROM (VALUES ...) 里丢掉 FROM 子句（实测编译结果只剩裸列名），
# 因此这里只声明匿名列，靠 AS claimed (id, level) 提供名字。
_CLAIMED_COLS = (
    column("id", PgUUID(as_uuid=True)),
    column("level", SmallInteger),
)


@dataclass
class ScanStats:
    """单次扫描的计数，最终写进结构化日志。"""

    scanned: int = 0
    processed: int = 0
    batches: int = 0
    events: dict[int, int] = field(
        default_factory=lambda: {LEVEL_L1: 0, LEVEL_L2: 0, LEVEL_L3: 0}
    )

    def add_event(self, level: int) -> None:
        self.events[level] = self.events.get(level, 0) + 1

    @property
    def event_total(self) -> int:
        """本轮新写入的事件总条数。"""
        return sum(self.events.values())

    @property
    def events_total(self) -> int:
        """event_total 的别名（日志与 README 里用 events_total 更贴近 JSON 字段名）。"""
        return self.event_total


def scan_once(
    session: Session,
    now: dt.datetime,
    thresholds: OverdueThresholds,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> ScanStats:
    """跑一次完整扫描并返回统计。

    每批一个事务：批内「条件更新去重列」与「写发件箱」同时提交，
    因此中途失败只会丢掉正在处理的那一批，已提交的批保留且不会重发。
    """
    if now.tzinfo is None:
        raise ValueError("now 必须带时区")
    if batch_size <= 0:
        raise ValueError("batch_size 必须为正整数")

    stats = ScanStats()
    cursor_due: dt.datetime | None = None
    cursor_id: uuid.UUID | None = None

    while True:
        rows = _fetch_batch(session, now, batch_size, cursor_due, cursor_id)
        if not rows:
            break
        stats.batches += 1
        _process_batch(session, rows, now, thresholds, stats)
        session.commit()
        stats.scanned += len(rows)
        stats.processed += len(rows)
        cursor_due = rows[-1].follow_up_due_at
        cursor_id = rows[-1].id
        if len(rows) < batch_size:
            break
    return stats


def _fetch_batch(
    session: Session,
    now: dt.datetime,
    batch_size: int,
    cursor_due: dt.datetime | None,
    cursor_id: uuid.UUID | None,
):
    """取下一批：状态白名单 + 未软删 + due 已过 + (due,id) 严格大于游标。"""
    stmt = (
        select(
            Lead.id,
            Lead.org_id,
            Lead.owner_user_id,
            Lead.follow_up_due_at,
            Lead.overdue_level_notified,
        )
        .where(Lead.status.in_(LeadStatus.scanned()))
        .where(Lead.deleted_at.is_(None))
        .where(Lead.follow_up_due_at.is_not(None))
        .where(Lead.follow_up_due_at < now)
        .order_by(Lead.follow_up_due_at.asc(), Lead.id.asc())
        .limit(batch_size)
    )
    if cursor_due is not None and cursor_id is not None:
        stmt = stmt.where(
            or_(
                Lead.follow_up_due_at > cursor_due,
                and_(Lead.follow_up_due_at == cursor_due, Lead.id > cursor_id),
            )
        )
    return session.execute(stmt).all()


def dedup_key(lead_id: uuid.UUID, level: int, due_at: dt.datetime) -> str:
    """事件幂等键：同一线索、同一等级、同一跟进时限只允许一行。

    due_at 用 UTC ISO8601 的定长形式，保证同一时刻在进程重启前后拼出同一个字符串。
    """
    return f"{lead_id}:{level}:{due_at.astimezone(dt.UTC).isoformat()}"


def _process_batch(
    session: Session,
    rows,
    now: dt.datetime,
    thresholds: OverdueThresholds,
    stats: ScanStats,
) -> None:
    """先用一次条件 UPDATE 抢占去重列，只有真正推进了列值的线索才写事件。"""
    candidates: list[tuple[uuid.UUID, int]] = []
    computed: dict[uuid.UUID, tuple[object, int, int]] = {}
    for row in rows:
        minutes = overdue_minutes(row.follow_up_due_at, now)
        level = overdue_level(minutes, thresholds)
        computed[row.id] = (row, minutes, level)
        if needs_notification(row.overdue_level_notified, level):
            candidates.append((row.id, level))

    if not candidates:
        return

    claimed = _claim_levels(session, candidates)
    if not claimed:
        return

    events: list[dict[str, object]] = []
    level_by_key: dict[str, int] = {}
    for lead_id in claimed:
        row, minutes, level = computed[lead_id]
        key = dedup_key(row.id, level, row.follow_up_due_at)
        level_by_key[key] = level
        events.append(
            {
                "id": uuid.uuid4(),
                "org_id": row.org_id,
                "event_type": EVENT_TYPE,
                "dedup_key": key,
                "payload": build_payload(
                    row.id, row.owner_user_id, row.follow_up_due_at, minutes, level
                ),
            }
        )

    for key in _insert_events(session, events):
        # 只统计真正插入的行：命中唯一索引被 ON CONFLICT DO NOTHING 吞掉的候选不计入。
        stats.add_event(level_by_key[key])


def _insert_events(session: Session, events: list[dict[str, object]]) -> list[str]:
    """多行 INSERT ... ON CONFLICT (org_id, dedup_key) WHERE dedup_key IS NOT NULL DO NOTHING。

    幂等键撞车时该行被静默跳过（同一线索同一等级同一跟进时限已经发过），
    返回真正落库行的 dedup_key；stats 只按这些行累加，因此重复运行不会虚增事件数。
    """
    if not events:
        return []
    stmt = (
        pg_insert(OutboxEvent)
        .values(events)
        .on_conflict_do_nothing(
            index_elements=["org_id", "dedup_key"],
            index_where=OutboxEvent.__table__.c.dedup_key.is_not(None),
        )
        .returning(OutboxEvent.dedup_key)
    )
    return [row[0] for row in session.execute(stmt)]


def needs_notification(notified: int | None, level: int) -> bool:
    """去重判定（应用层预筛）：本跟进时限内没发过，或当前等级比已发等级更高。

    主路径靠 crm.leads.service 在顺延/重置跟进时限时把 overdue_level_notified 清空，
    清空后第一条即命中，新时限从 L1 重新计发。判定只有这两个条件，不比较任何时间值：
    「是否同一段跟进时限」完全由 service 的清空动作表达。

    真正的并发兜底在 _claim_levels 的条件更新里，重复发送的最终兜底在事件表的
    dedup_key 唯一索引（见 _insert_events）。这个函数只做批量预筛，减少一次 UPDATE 往返。
    """
    return notified is None or notified < level


def _claim_levels(session: Session, candidates: list[tuple[uuid.UUID, int]]) -> list[uuid.UUID]:
    """条件 UPDATE 抢占去重列：(列值为空 or 旧等级更小) RETURNING id。

    这是比 Redis 锁更强的数据库级兜底：即使两个实例同时跑（锁过期或锁失效），
    只有真正把列值往前推进的那次 UPDATE 能 RETURNING 到行，另一次拿到 0 行、不写事件。
    同一批里同一线索只保留最高等级，避免重复键。
    """
    highest: dict[uuid.UUID, int] = {}
    for lead_id, level in candidates:
        current = highest.get(lead_id)
        if current is None or level > current:
            highest[lead_id] = level

    rows = [(lead_id, level) for lead_id, level in highest.items()]
    v = values(*_CLAIMED_COLS, name="claimed").data(rows).alias("claimed")
    lead = Lead.__table__
    stmt = (
        update(lead)
        .where(lead.c.id == v.c.id)
        .where(
            or_(
                lead.c.overdue_level_notified.is_(None),
                lead.c.overdue_level_notified < v.c.level,
            )
        )
        .values(overdue_level_notified=v.c.level, updated_at=func.now())
        .returning(lead.c.id)
        .execution_options(synchronize_session=False)
    )
    return [row[0] for row in session.execute(stmt)]
