import datetime as dt


def lv(m):                                  # 分级：1440 / 4320 分钟
    return 1 if m < 1440 else (2 if m < 4320 else 3)


def bump(row, due):                         # 复刻触发器：due 真实变化才 +1
    row["gen"] += row["due"] != due
    row["due"] = due


def scan(row, now):                         # 未发过 / 新窗口 / 等级升高才发
    lvl = lv(int((now - row["due"]).total_seconds() // 60))
    fire = row["sent"] is None or row["gen"] > row["sent_gen"] or row["sent"] < lvl
    if fire:
        row["sent"], row["sent_gen"] = lvl, row["gen"]
    return lvl if fire else None


T0 = dt.datetime(2026, 12, 9, 12, tzinfo=dt.UTC)
DUE = T0 - dt.timedelta(minutes=30)
row = {"due": DUE, "gen": 0, "sent": None, "sent_gen": 0}
print([scan(row, T0) for _ in range(3)], row["gen"])          # 同窗口连跑三次
bump(row, row["due"])
print(scan(row, T0), row["gen"])                              # due 原值回写
later = T0 + dt.timedelta(hours=5)
bump(row, later)
print(scan(row, later + dt.timedelta(minutes=30)), row["gen"])  # 改写出新窗口
row = {"due": DUE, "gen": 0, "sent": None, "sent_gen": 0}
scan(row, T0)
kept = row["due"]
bump(row, T0 + dt.timedelta(hours=100))
bump(row, kept)                             # 重置回与上次发事件相同的值
print(scan(row, T0), row["due"] == kept, row["gen"])
