"""扫描核心：按 (follow_up_due_at, id) 游标分批，分级并在同一事务写事件与去重列。"""

from __future__ import annotations

import datetime as dt
import uuid
from dataclasses import dataclass, field

from sqlalchemy import DateTime, SmallInteger, and_, column, func, or_, select, update, values
from sqlalchemy.dialects.postgresql import UUID as PgUUID
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from crm.leads.overdue import (
    EVENT_TYPE,
    LEVEL_L1,
    LEVEL_L2,
    LEVEL_L3,
    OverdueThresholds,
    build_payload,
    is_new_window,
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
    column("due_at", DateTime(timezone=True)),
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
            Lead.overdue_notified_window,
            Lead.follow_up_window,
            Lead.overdue_notified_due_at,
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


def _process_batch(
    session: Session,
    rows,
    now: dt.datetime,
    thresholds: OverdueThresholds,
    stats: ScanStats,
) -> None:
    """先用一次条件 UPDATE 抢占去重列，只有真正推进了列值（或进入新窗口）的线索才写事件。"""
    candidates: list[tuple[uuid.UUID, int, dt.datetime]] = []
    computed: dict[uuid.UUID, tuple[object, int, int]] = {}
    for row in rows:
        minutes = overdue_minutes(row.follow_up_due_at, now)
        level = overdue_level(minutes, thresholds)
        computed[row.id] = (row, minutes, level)
        if needs_notification(
            row.overdue_level_notified,
            level,
            row.overdue_notified_due_at,
            row.follow_up_due_at,
            row.overdue_notified_window,
            row.follow_up_window,
        ):
            candidates.append((row.id, level, row.follow_up_due_at))

    if not candidates:
        return

    claimed = _claim_levels(session, candidates)
    if not claimed:
        return

    events: list[dict[str, object]] = []
    for lead_id in claimed:
        row, minutes, level = computed[lead_id]
        events.append(
            {
                "id": uuid.uuid4(),
                "org_id": row.org_id,
                "event_type": EVENT_TYPE,
                "payload": build_payload(
                    row.id, row.owner_user_id, row.follow_up_due_at, minutes, level
                ),
            }
        )
        stats.add_event(level)
    session.execute(insert(OutboxEvent), events)


def needs_notification(
    notified: int | None,
    level: int,
    notified_due_at: dt.datetime | None = None,
    follow_up_due_at: dt.datetime | None = None,
    notified_window: int | None = None,
    current_window: int | None = None,
) -> bool:
    """去重判定（应用层第一道闸）：未发过、等级升高、或已进入新的跟进时限窗口才发。

    - 已发等级为空 → 发；
    - 当前窗口代数高于已发事件所属代数 → 时限被改写过，新窗口从 L1 重新计发；
    - 当前等级高于已发等级 → 发（同一窗口内升级）；
    - 其余（同一窗口、同级或更低等级）→ 不发。

    窗口靠代数（follow_up_window）判定，不比较 due 的绝对值：时限若被重置回一个与
    上次发事件时相同的值，值相等但代数已 +1，仍能识别为新窗口，不会漏报。
    只有历史数据（notified_window 为空）才退回按 due 值比较。

    真正的并发兜底在 _claim_levels 的数据库条件更新里；这个函数只做批量预筛，
    避免为已发过的线索生成候选、减少一次 UPDATE 的往返。
    """
    if notified is not None and notified_window is not None and current_window is not None:
        if current_window > notified_window:
            return True
    elif follow_up_due_at is not None and is_new_window(
        notified, notified_due_at, follow_up_due_at
    ):
        return True
    return notified is None or notified < level


def _claim_levels(
    session: Session, candidates: list[tuple[uuid.UUID, int, dt.datetime]]
) -> list[uuid.UUID]:
    """条件 UPDATE 抢占去重列：(列值为空 or 旧等级更小 or 窗口代数前进) RETURNING id。

    这是比 Redis 锁更强的数据库级兜底：即使两个实例同时跑（锁过期或锁失效），
    只有真正把列值往前推进的那次 UPDATE 能 RETURNING 到行，另一次拿到 0 行、不写事件。
    第三个放行条件是「新窗口」：follow_up_window 被触发器 +1 后，已发代数（哪怕是 3 级）
    都不再压制新窗口，否则新时限里的 L1 会被永久漏报。代数比较天然免疫「重置回旧值」：
    值可以重复，代数只增不减。
    同一批里同一线索只保留最高等级，避免重复键。
    """
    highest: dict[uuid.UUID, tuple[int, dt.datetime]] = {}
    for lead_id, level, due_at in candidates:
        current = highest.get(lead_id)
        if current is None or level > current[0]:
            highest[lead_id] = (level, due_at)

    rows = [(lead_id, level, due_at) for lead_id, (level, due_at) in highest.items()]
    v = values(*_CLAIMED_COLS, name="claimed").data(rows).alias("claimed")
    lead = Lead.__table__
    stmt = (
        update(lead)
        .where(lead.c.id == v.c.id)
        .where(
            or_(
                lead.c.overdue_level_notified.is_(None),
                lead.c.overdue_level_notified < v.c.level,
                lead.c.follow_up_window > lead.c.overdue_notified_window,
            )
        )
        .values(
            overdue_level_notified=v.c.level,
            overdue_notified_window=lead.c.follow_up_window,
            overdue_notified_due_at=v.c.due_at,
            updated_at=func.now(),
        )
        .returning(lead.c.id)
        .execution_options(synchronize_session=False)
    )
    return [row[0] for row in session.execute(stmt)]
