"""离线自验：标准库复刻两层去重。每条输出带标签与断言。"""

from __future__ import annotations

import datetime as dt
import sys


def level_of(minutes: int) -> int:
    """不足 24h -> L1，不足 72h -> L2，其余 L3。"""
    return 1 if minutes < 1440 else (2 if minutes < 4320 else 3)


def scan(row: dict, now: dt.datetime, events: set[str]) -> int | None:
    """一轮扫描：先过去重列再落事件；返回本轮写入的等级，未写入为 None。"""
    level = level_of(int((now - row["due"]).total_seconds() // 60))
    if row["notified"] is not None and row["notified"] >= level:
        return None                          # 第一层：本时限内已发过同级或更高
    row["notified"] = level                           # 条件 UPDATE 推进去重列
    key = f"lead-1:{level}:{row['due'].astimezone(dt.UTC).isoformat()}"
    if key in events:
        return None                          # 第二层：幂等键已在，ON CONFLICT 吞掉
    events.add(key)
    return level


def reschedule(row: dict, new_due: dt.datetime) -> None:
    """service：改 due 与清空等级，同一个动作。"""
    row["due"], row["notified"] = new_due, None


T0 = dt.datetime(2026, 12, 9, 12, tzinfo=dt.UTC)
BASE = T0 - dt.timedelta(minutes=30)


def main() -> int:
    row, events = {"due": BASE, "notified": None}, set()      # 一：同一时限连跑三次
    fired = [scan(row, T0, events) for _ in range(3)]
    print(f"same window x3            -> fired={fired} events={len(events)}")
    assert fired.count(None) == 2 and len(events) == 1

    later = T0 + dt.timedelta(hours=30)                      # 二：升 L2，再跑不重复
    escalated = [scan(row, later, events), scan(row, later, events)]
    print(f"escalate to L2, run twice -> fired={escalated} events={len(events)}")
    assert escalated == [2, None] and len(events) == 2

    row, events = {"due": BASE, "notified": None}, set()      # 三：重置回发事件时同一个值
    scan(row, T0, events)
    sent_due = row["due"]
    reschedule(row, T0 + dt.timedelta(hours=100))
    reschedule(row, sent_due)
    after_reset = scan(row, T0, events)
    print(f"reset to the same due     -> same_due={row['due'] == sent_due} "
          f"fired={after_reset} events={len(events)}")
    assert row["due"] == sent_due and after_reset is None and len(events) == 1

    events = {f"lead-1:1:{BASE.astimezone(dt.UTC).isoformat()}"}   # 四：崩溃重入
    row = {"due": BASE, "notified": None}
    replayed = scan(row, T0, events)
    print(f"crash replay              -> fired={replayed} events={len(events)}")
    assert replayed is None and len(events) == 1

    row, events = {"due": BASE, "notified": None}, set()      # 五：新时限逾期 30 小时
    scan(row, T0, events)
    reschedule(row, T0 - dt.timedelta(hours=30))
    new_level = scan(row, T0, events)
    print(f"new due, 30h overdue      -> fired={new_level} events={len(events)}")
    assert new_level == 2 and len(events) == 2

    print("ALL SCENARIOS OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
