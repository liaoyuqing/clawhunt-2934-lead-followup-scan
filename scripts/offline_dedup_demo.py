"""离线自验：不连库、不连 Redis，只用标准库复刻去重判定与 service 清空。"""

import datetime as dt

L2, L3 = 24 * 60, 72 * 60


def level_of(m):                      # 不足 24h -> L1，不足 72h -> L2，其余 L3
    return 1 if m < L2 else (2 if m < L3 else 3)


def scan(row, now):                   # 三条放行条件，命中就发一条并写回列
    lvl = level_of(int((now - row["due"]).total_seconds() // 60))
    fire = (row["notified"] is None or row["notified"] < lvl
            or row["notified_due"] != row["due"])
    if fire:
        row["notified"], row["notified_due"] = lvl, row["due"]
    return lvl if fire else None


def reschedule(row, new_due):         # service：改 due 与清空两列同一动作
    row.update({"due": new_due, "notified": None, "notified_due": None})


T0 = dt.datetime(2026, 12, 9, 12, tzinfo=dt.UTC)
DUE = T0 - dt.timedelta(minutes=30)
row = {"due": DUE, "notified": None, "notified_due": None}
print([scan(row, T0) for _ in range(3)], row["notified"])   # 同一时限连跑三次
reschedule(row, DUE)                                       # 重置回同一个值
print(scan(row, T0), row["notified"])                      # 仍发 L1
scan(row, T0)
row["due"] = T0 - dt.timedelta(hours=30)                   # 绕过 service 只改 due
print(scan(row, T0), row["notified"])                      # 兜底补 L2
row = {"due": DUE, "notified": 3, "notified_due": DUE}     # 旧等级 3 还在
row["due"] = T0 - dt.timedelta(minutes=45)
print(scan(row, T0), row["notified"])                      # 仍补 L1
