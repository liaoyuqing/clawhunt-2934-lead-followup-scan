"""离线自验：标准库复刻「一列去重 + 单事务恰好一次」，每行带标签、每场景带断言。"""

from __future__ import annotations

import datetime as dt
import sys


def level_of(minutes: int) -> int:
    """不足 24h -> L1，不足 72h -> L2，其余 L3。"""
    return 1 if minutes < 1440 else (2 if minutes < 4320 else 3)


def commit(lead: dict, events: list[dict], bump: int | None) -> None:
    """一个事务：列推进与事件写入一起生效，抛异常则都不生效。"""
    lead["notified"] = bump
    if bump is not None:
        events.append({"lead": lead["id"], "level": bump})


def scan(lead: dict, now: dt.datetime, events: list[dict], *, crash: bool = False) -> int | None:
    """一轮扫描：判据只有 overdue_level_notified。crash=True 模拟事务内崩溃。

    返回本轮真正写入的等级；未写入（已发同级或更高）返回 None。
    """
    level = level_of(int((now - lead["due"]).total_seconds() // 60))
    if lead["notified"] is not None and lead["notified"] >= level:
        return None
    if crash:
        raise RuntimeError("事务内崩溃：列推进与事件一起回滚")
    commit(lead, events, level)
    return level


def reschedule(lead: dict, new_due: dt.datetime) -> None:
    """service：改 due 与清空等级列，同一个动作。"""
    lead["due"], lead["notified"] = new_due, None


T0 = dt.datetime(2026, 12, 9, 12, tzinfo=dt.UTC)
BASE = T0 - dt.timedelta(minutes=30)


def main() -> int:
    lead, events = {"id": "lead-1", "due": BASE, "notified": None}, []

    fired = [scan(lead, T0, events) for _ in range(3)]
    print(f"same window x3            -> fired={fired} events={len(events)}")
    assert fired == [1, None, None] and len(events) == 1

    later = T0 + dt.timedelta(hours=30)
    escalated = [scan(lead, later, events), scan(lead, later, events)]
    print(f"escalate to L2, run twice -> fired={escalated} events={len(events)}")
    assert escalated == [2, None] and len(events) == 2

    lead, events = {"id": "lead-1", "due": BASE, "notified": None}, []
    scan(lead, T0, events)
    sent_due = lead["due"]
    reschedule(lead, T0 + dt.timedelta(hours=100))
    reschedule(lead, sent_due)
    same_due = lead["due"] == sent_due
    after_reset = scan(lead, T0, events)
    print(f"reset to the same due     -> same_due={same_due} fired={after_reset} "
          f"events={len(events)}")
    assert same_due and after_reset == 1 and len(events) == 2

    lead, events = {"id": "lead-1", "due": BASE, "notified": None}, []
    try:
        scan(lead, T0, events, crash=True)
    except RuntimeError:
        pass
    rolled_back = lead["notified"] is None and len(events) == 0
    retried = scan(lead, T0, events)
    print(f"crash inside transaction  -> rolled_back={rolled_back} "
          f"retry={retried} events={len(events)}")
    assert rolled_back and retried == 1 and len(events) == 1

    lead, events = {"id": "lead-1", "due": BASE, "notified": None}, []
    scan(lead, T0, events)
    reschedule(lead, T0 - dt.timedelta(hours=30))
    new_level = scan(lead, T0, events)
    print(f"new due, 30h overdue      -> fired={new_level} events={len(events)}")
    assert new_level == 2 and len(events) == 2

    print("ALL SCENARIOS OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
