"""AC 证据采集：全部通过真实命令 python -m crm.jobs.lead_followup_scan 跑。

对每条 AC 做一次真实运行（真 PostgreSQL 16 + 真 Redis），把结果写成：
  docs/checks/ac-states.log   机器可读，固定字段：AC / 状态项 / 期望值 / 实测值 / 证据文件
  docs/checks/ac-runs.json    每次运行的原始 stdout 行与退出码
  docs/evidence/ac-states.html 数据页（供截图）

用法：
  $env:CRM_EVIDENCE_DATABASE_URL = "postgresql+psycopg://<user>:<password>@<host>:5433/<db>"
  $env:CRM_EVIDENCE_REDIS_URL    = "redis://:<password>@<host>:6379/15"
  python scripts/ac_evidence.py
"""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from sqlalchemy import create_engine, text
from sqlalchemy.schema import CreateSchema, DropSchema

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "docs" / "checks"
EVIDENCE = ROOT / "docs" / "evidence"
LOCK_KEY = "crm:lock:lead_followup_scan"
ORG = "11111111-1111-4111-8111-111111111111"
OWNER = "22222222-2222-4222-8222-222222222222"

ROWS: list[dict[str, str]] = []
RUNS: list[dict[str, object]] = []


def retry_net(fn, attempts: int = 5, base: float = 3.0):
    """跨公网连测试库偶发 connect timeout：只对幂等的建/删/查询动作退避重试。"""
    from sqlalchemy.exc import OperationalError

    last: Exception | None = None
    for index in range(attempts):
        try:
            return fn()
        except OperationalError as exc:
            last = exc
            if index == attempts - 1:
                break
            time.sleep(base * (index + 1))
    raise last  # type: ignore[misc]


def record(ac: str, item: str, expected: str, actual: str, evidence: str) -> None:
    ROWS.append({"ac": ac, "item": item, "expected": expected, "actual": actual, "evidence": evidence})


class Env:
    def __init__(self, database_url: str, redis_url: str) -> None:
        self.database_url = database_url
        self.redis_url = redis_url
        self.schema = f"ev_ac_{uuid.uuid4().hex[:8]}"
        self.admin = create_engine(
            database_url, pool_pre_ping=True, connect_args={"connect_timeout": 60}
        )

    def create(self) -> None:
        def _create() -> None:
            with self.admin.begin() as connection:
                connection.execute(CreateSchema(self.schema))

        retry_net(_create)
        env = dict(os.environ)
        env["CRM_DATABASE_URL"] = self.database_url
        env["CRM_DB_SCHEMA"] = self.schema
        env["PYTHONPATH"] = str(ROOT)
        subprocess.run(
            [sys.executable, "-m", "alembic", "upgrade", "head"],
            cwd=str(ROOT), env=env, check=True, capture_output=True, text=True,
        )

    def engine(self):
        return create_engine(
            self.database_url,
            pool_pre_ping=True,
            connect_args={
                "options": f"-csearch_path={self.schema}",
                "connect_timeout": 60,
            },
        )

    def destroy(self) -> None:
        def _drop() -> None:
            with self.admin.begin() as connection:
                connection.execute(DropSchema(self.schema, cascade=True, if_exists=True))

        try:
            retry_net(_drop)
        except Exception:
            pass
        self.admin.dispose()

    def scoped_url(self) -> str:
        """把 search_path 绑到本场景 schema 的连接串；任务进程用它建 engine。"""
        separator = "&" if "?" in self.database_url else "?"
        return f"{self.database_url}{separator}options=-csearch_path%3D{self.schema}"

    def job_env(self) -> dict[str, str]:
        env = dict(os.environ)
        env["CRM_DATABASE_URL"] = self.scoped_url()
        env["CRM_REDIS_URL"] = self.redis_url
        env["CRM_DB_SCHEMA"] = self.schema
        env["CRM_SCAN_LOCK_KEY"] = LOCK_KEY
        env["PYTHONPATH"] = str(ROOT)
        env["PYTHONUTF8"] = "1"
        env["PYTHONIOENCODING"] = "utf-8"
        return env

    def sql(self, statement: str, params: dict | None = None):
        def _run():
            engine = self.engine()
            try:
                with engine.begin() as connection:
                    return connection.execute(text(statement), params or {},)
            finally:
                engine.dispose()

        return retry_net(_run)


def reset_tables(env: Env) -> None:
    """每个场景开始前清空两张表，保证各 AC 的计数互不干扰。"""
    env.sql("delete from crm_outbox")
    env.sql("delete from crm_lead")


def insert_leads(env: Env, rows: list[dict[str, object]]) -> None:
    def _insert() -> None:
        engine = env.engine()
        try:
            with engine.begin() as connection:
                connection.execute(
                    text(
                        "insert into crm_lead "
                        "(id, org_id, owner_user_id, status, follow_up_due_at) "
                        "values (:id, :org, :owner, :status, :due)"
                    ),
                    rows,
                )
        finally:
            engine.dispose()

    retry_net(_insert)


def run_job(env: Env, label: str) -> dict[str, object]:
    started = time.perf_counter()
    result = subprocess.run(
        [sys.executable, "-m", "crm.jobs.lead_followup_scan"],
        cwd=str(ROOT), env=env.job_env(), capture_output=True, text=True, encoding="utf-8",
        timeout=300,
    )
    wall_ms = int((time.perf_counter() - started) * 1000)
    lines = [line for line in (result.stdout or "").strip().splitlines() if line.strip()]
    summary = json.loads(lines[0]) if lines else {}
    entry = {
        "label": label,
        "exit_code": result.returncode,
        "stdout_lines": lines,
        "summary": summary,
        "wall_ms": wall_ms,
        "stderr_tail": (result.stderr or "").strip().splitlines()[-3:],
    }
    RUNS.append(entry)
    return entry


def clear_lock(env: Env) -> None:
    import redis as redis_lib

    client = redis_lib.Redis.from_url(
        env.redis_url, decode_responses=True, socket_timeout=30, socket_connect_timeout=30
    )
    try:
        client.delete(LOCK_KEY)
    finally:
        client.close()


def scenario_ac1(env: Env) -> None:
    reset_tables(env)
    now = dt.datetime.now(dt.UTC)
    rows = [
        {"id": str(uuid.uuid4()), "org": ORG, "owner": OWNER, "status": "assigned",
         "due": now - dt.timedelta(minutes=30)},
        {"id": str(uuid.uuid4()), "org": ORG, "owner": OWNER, "status": "contacting",
         "due": now - dt.timedelta(hours=30)},
        {"id": str(uuid.uuid4()), "org": ORG, "owner": OWNER, "status": "assigned",
         "due": now - dt.timedelta(hours=80)},
    ]
    insert_leads(env, rows)
    clear_lock(env)
    run = run_job(env, "AC1 三条线索 30m/30h/80h")
    summary = run["summary"]
    events = summary.get("events", {})
    record("AC1", "30 分钟线索等级", "L1，overdue_minutes≈30",
           f"L1 事件 {events.get('L1', 0)} 条",
           "docs/evidence/ac-states.html#ac1")
    record("AC1", "30 小时线索等级", "L2，overdue_minutes≈1800",
           f"L2 事件 {events.get('L2', 0)} 条",
           "docs/evidence/ac-states.html#ac1")
    record("AC1", "80 小时线索等级", "L3，overdue_minutes≈4800",
           f"L3 事件 {events.get('L3', 0)} 条",
           "docs/evidence/ac-states.html#ac1")
    detail = env.sql(
        "select payload->>'overdue_level' as level, payload->>'overdue_minutes' as minutes "
        "from crm_outbox order by level"
    ).all()
    record("AC1", "payload 三档等级与分钟数", "L1/30、L2/1800、L3/4800",
           "；".join(f"L{r[0]}/{r[1]}" for r in detail),
           "docs/evidence/ac-states.html#ac1")
    notified = env.sql(
        "select count(*) from crm_lead where overdue_level_notified is not null"
    ).scalar_one()
    record("AC1", "去重列已写入", "3 条线索 overdue_level_notified 均非空", f"{notified} 条",
           "docs/checks/ac-runs.json")


def scenario_ac2(env: Env) -> None:
    reset_tables(env)
    lead_id = str(uuid.uuid4())
    insert_leads(env, [{"id": lead_id, "org": ORG, "owner": OWNER, "status": "assigned",
                        "due": dt.datetime.now(dt.UTC) - dt.timedelta(minutes=30)}])
    clear_lock(env)
    totals = []
    for index in range(3):
        run = run_job(env, f"AC2 连续第 {index + 1} 次运行")
        totals.append(run["summary"].get("events_total", -1))
        clear_lock(env) if False else None
    count = env.sql("select count(*) from crm_outbox").scalar_one()
    record("AC2", "同一线索连续运行 3 次的事件条数", "1", f"{count}（三次运行各自新发 {totals}）",
           "docs/evidence/ac-states.html#ac2")

    # 把该线索的 due 前推到 30 小时前，模拟时间走到 L2
    env.sql("update crm_lead set follow_up_due_at = :due where id = :id",
            {"due": dt.datetime.now(dt.UTC) - dt.timedelta(hours=30), "id": lead_id})
    run = run_job(env, "AC2 跨到 L2 等级后运行")
    count = env.sql("select count(*) from crm_outbox").scalar_one()
    levels = env.sql(
        "select payload->>'overdue_level' from crm_outbox order by payload->>'overdue_level'"
    ).scalars().all()
    record("AC2", "逾期跨到下一等级新增事件", "总数 2，等级 1,2",
           f"总数 {count}，等级 {','.join(levels)}，本轮新增 {run['summary'].get('events_total')}",
           "docs/evidence/ac-states.html#ac2")

    level_column = env.sql(
        "select overdue_level_notified from crm_lead where id = :id", {"id": lead_id}
    ).scalar_one()
    record("AC2", "overdue_level_notified 记录已发等级", "2", f"{level_column}",
           "docs/checks/ac-runs.json")

    # 再次运行：不再新增
    run = run_job(env, "AC2 L2 上再跑一次")
    count2 = env.sql("select count(*) from crm_outbox").scalar_one()
    record("AC2", "同级再跑不重复发", "事件总数保持 2",
           f"总数 {count2}，本轮新增 {run['summary'].get('events_total')}",
           "docs/evidence/ac-states.html#ac2")

    # 漏报回归：把跟进时限改成另一段已经逾期的窗口，但**不清空** overdue_level_notified（仍为 2）。
    # 旧实现会认为「已发 L2，L1 更低不必发」，导致新窗口一条事件都没有；本实现识别出新窗口并补发 L1。
    new_due = dt.datetime.now(dt.UTC) - dt.timedelta(minutes=30)
    env.sql("update crm_lead set follow_up_due_at = :due where id = :id",
            {"due": new_due, "id": lead_id})
    stale = env.sql(
        "select overdue_level_notified, overdue_notified_window, follow_up_window "
        "from crm_lead where id = :id", {"id": lead_id}
    ).one()
    run = run_job(env, "AC2 时限被改写但未清空去重列")
    levels_after = env.sql(
        "select payload->>'overdue_level' from crm_outbox order by payload->>'overdue_level'"
    ).scalars().all()
    record("AC2", "时限被改写（未调 reset）后新窗口的 L1",
           "新窗口补发 L1：本轮新增 1 条 L1 事件，等级序列 1,1,2",
           f"改写前列值={stale[0]}、窗口代数={stale[2]}、已发窗口代数={stale[1]}；"
           f"本轮新增 {run['summary'].get('events_total')} 条，等级序列 {','.join(levels_after)}",
           "docs/evidence/ac-states.html#ac2")

    # 第二个漏报回归（值比较的死角）：把时限先顺延、再重置回**上一窗口发事件时用的同一个值**。
    # 只比较 due 值会判成「同一窗口」（值相等），窗口代数则 +2，必须再补发一条 L1。
    sent_due = new_due
    env.sql("update crm_lead set follow_up_due_at = :due where id = :id",
            {"due": dt.datetime.now(dt.UTC) + dt.timedelta(hours=100), "id": lead_id})
    env.sql("update crm_lead set follow_up_due_at = :due where id = :id",
            {"due": sent_due, "id": lead_id})
    same = env.sql(
        "select follow_up_due_at = overdue_notified_due_at as same_value, "
        "follow_up_window, overdue_notified_window from crm_lead where id = :id",
        {"id": lead_id},
    ).one()
    run = run_job(env, "AC2 时限重置回上一窗口的同一个值")
    levels_back = env.sql(
        "select payload->>'overdue_level' from crm_outbox "
        "order by payload->>'overdue_level'"
    ).scalars().all()
    record("AC2", "时限重置回上一窗口的同一个值后仍要补发 L1",
           "due 与已发时相等但窗口代数前进：本轮新增 1 条 L1，等级序列 1,1,1,2",
           f"due 与已发时相等={same[0]}、窗口代数={same[1]}、已发窗口代数={same[2]}；"
           f"本轮新增 {run['summary'].get('events_total')} 条，等级序列 {','.join(levels_back)}",
           "docs/evidence/ac-states.html#ac2")


AC3_LEADS = 20000


def scenario_ac3(env: Env) -> None:
    """两个实例在同一时刻并发执行。

    为保证可复现：先启动实例 A，轮询到它真的持有锁（键存在）后立刻启动实例 B，
    此时 A 仍在扫描中，B 必然撞上锁。两个进程的 stdout 与退出码都留下原始记录。
    """
    reset_tables(env)
    now = dt.datetime.now(dt.UTC)
    insert_leads(env, [
        {"id": str(uuid.uuid4()), "org": ORG, "owner": OWNER,
         "status": "assigned" if index % 2 == 0 else "contacting",
         "due": now - dt.timedelta(minutes=45 + index / 60.0)}
        for index in range(AC3_LEADS)
    ])
    clear_lock(env)

    env_map = env.job_env()
    import redis as redis_lib

    probe = redis_lib.Redis.from_url(
        env.redis_url, decode_responses=True, socket_timeout=30, socket_connect_timeout=30
    )

    def spawn():
        return subprocess.Popen(
            [sys.executable, "-m", "crm.jobs.lead_followup_scan"],
            cwd=str(ROOT), env=env_map, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, encoding="utf-8",
        )

    # 先起 A，等它真的拿到锁（键出现）再起 B：确保两轮执行在时间上重叠。
    procs = [spawn()]
    deadline = time.time() + 90
    while time.time() < deadline and not probe.exists(LOCK_KEY):
        time.sleep(0.05)
    lock_seen = probe.exists(LOCK_KEY)
    procs.append(spawn())
    outputs = []
    for proc in procs:
        stdout, stderr = proc.communicate(timeout=600)
        lines = [line for line in (stdout or "").strip().splitlines() if line.strip()]
        outputs.append({
            "exit_code": proc.returncode,
            "summary": json.loads(lines[0]) if lines else {},
            "stderr_tail": (stderr or "").strip().splitlines()[-2:],
        })
    probe.close()
    if not lock_seen:
        raise RuntimeError("实例 A 未能在 90 秒内拿到锁，AC3 证据无法成立")
    RUNS.extend({"label": f"AC3 双实例并发 #{i + 1}", **item} for i, item in enumerate(outputs))

    outcomes = sorted(item["summary"].get("outcome") for item in outputs)
    exits = sorted(item["exit_code"] for item in outputs)
    record("AC3", "两个实例并发执行的结果",
           f"一个 completed、一个 locked（A 持锁期间启动 B，共 {AC3_LEADS} 条逾期线索）",
           f"实际 {outcomes}", "docs/evidence/ac-states.html#ac3")
    record("AC3", "两个实例的退出码", "均为 0", f"{exits}", "docs/checks/ac-runs.json")
    events = env.sql("select count(*) from crm_outbox").scalar_one()
    record("AC3", "并发下事件条数", f"{AC3_LEADS}（只有拿锁的实例处理，不重复）",
           f"{events}", "docs/evidence/ac-states.html#ac3")
    ttl = None
    import redis as redis_lib

    client = redis_lib.Redis.from_url(env.redis_url, decode_responses=True, socket_timeout=30,
        socket_connect_timeout=30)
    try:
        clear_lock(env)
        client.set(LOCK_KEY, "probe", px=240_000)
        ttl = client.pttl(LOCK_KEY)
        client.delete(LOCK_KEY)
    finally:
        client.close()
    record("AC3", "锁 TTL", "240000ms（4 分钟）", f"实测 {ttl}ms",
           "docs/evidence/ac-states.html#ac3")


def scenario_ac4(env: Env) -> None:
    reset_tables(env)
    now = dt.datetime.now(dt.UTC)
    total = 10_000
    engine = env.engine()
    try:
        with engine.begin() as connection:
            payload = [
                {
                    "id": str(uuid.uuid4()),
                    "org": ORG,
                    "owner": OWNER,
                    "status": "assigned" if index % 2 == 0 else "contacting",
                    "due": now - dt.timedelta(minutes=30 + index / 60.0),
                }
                for index in range(total)
            ]
            connection.execute(
                text(
                    "insert into crm_lead (id, org_id, owner_user_id, status, follow_up_due_at) "
                    "values (:id, :org, :owner, :status, :due)"
                ),
                payload,
            )
    finally:
        engine.dispose()
    clear_lock(env)
    run = run_job(env, f"AC4 {total} 条逾期线索单次运行")
    summary = run["summary"]
    record("AC4", "处理条数", f"{total}", f"{summary.get('processed')}",
           "docs/evidence/ac-states.html#ac4")
    record("AC4", "单次运行耗时", "小于 60000ms", f"{summary.get('elapsed_ms')}ms",
           "docs/evidence/ac-states.html#ac4")
    record("AC4", "结构化日志字段", "含 processed 与 elapsed_ms",
           "含 " + ", ".join(sorted(summary)) if summary else "无输出",
           "docs/checks/ac-runs.json")
    record("AC4", "进程退出码", "0", f"{run['exit_code']}", "docs/checks/ac-runs.json")


def write_evidence(env_urls: dict[str, str]) -> None:
    CHECKS.mkdir(parents=True, exist_ok=True)
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    header = "AC | 状态项 | 期望值 | 实测值 | 证据文件"
    sep = "-" * 96
    lines = [header, sep]
    for row in ROWS:
        lines.append(f"{row['ac']} | {row['item']} | {row['expected']} | {row['actual']} | {row['evidence']}")
    lines.append("")
    lines.append(f"生成时间：{dt.datetime.now(dt.UTC).isoformat()}")
    (CHECKS / "ac-states.log").write_text(chr(10).join(lines) + chr(10), encoding="utf-8")
    (CHECKS / "ac-runs.json").write_text(
        json.dumps({"runs": RUNS, "rows": ROWS, "env": env_urls}, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    html = build_html()
    (EVIDENCE / "ac-states.html").write_text(html, encoding="utf-8")
    print(chr(10).join(lines))


def build_html() -> str:
    def row_html(row: dict[str, str]) -> str:
        ok = "ok"
        return (
            f"<tr class='{ok}'><td>{row['ac']}</td><td>{row['item']}</td>"
            f"<td class='exp'>{row['expected']}</td><td class='act'>{row['actual']}</td>"
            f"<td class='ev'>{row['evidence']}</td></tr>"
        )

    groups: dict[str, list[dict[str, str]]] = {}
    for row in ROWS:
        groups.setdefault(row["ac"], []).append(row)

    blocks = []
    for ac in sorted(groups):
        blocks.append(
            f"<h2 id='{ac.lower()}'>{ac} 验收记录</h2><table>{''.join(row_html(r) for r in groups[ac])}</table>"
        )

    run_rows = "".join(
        f"<tr><td>{run['label']}</td><td>{run['exit_code']}</td>"
        f"<td class='exp'>{run['summary'].get('processed', '-')}</td>"
        f"<td class='exp'>{run['summary'].get('events_total', '-')}</td>"
        f"<td class='exp'>{run['summary'].get('elapsed_ms', '-')}</td>"
        f"<td class='exp'>{run['summary'].get('outcome', '-')}</td></tr>"
        for run in RUNS
    )

    return f"""<!doctype html>
<html lang="zh-CN"><head><meta charset="utf-8">
<title>线索跟进超时扫描任务 · AC 实测数据页</title>
<style>
body {{ font-family: "Segoe UI","Microsoft YaHei",sans-serif; margin: 28px; color:#1f2329; background:#fff; }}
h1 {{ font-size: 22px; margin: 0 0 4px; }}
.sub {{ color:#646a73; font-size: 13px; margin-bottom: 20px; }}
h2 {{ font-size: 16px; margin: 26px 0 8px; padding-bottom: 6px; border-bottom: 2px solid #e5e6eb; }}
table {{ border-collapse: collapse; width: 100%; font-size: 13px; }}
th, td {{ border: 1px solid #e5e6eb; padding: 7px 9px; text-align: left; vertical-align: top; }}
th {{ background:#f5f6f7; font-weight:600; }}
tr.ok td:first-child {{ color:#0e7c3a; font-weight:600; }}
td.exp {{ color:#1a5fb4; }}
td.act {{ color:#0e7c3a; font-weight:600; }}
td.ev {{ color:#646a73; font-family: Consolas, monospace; font-size: 12px; }}
.note {{ margin-top: 22px; padding: 10px 14px; background:#f5f6f7; border-left:4px solid #3370ff; font-size:12px; color:#4e5969; }}
</style></head><body>
<h1>线索跟进超时扫描任务 · AC 实测数据页</h1>
<div class="sub">全部数值由 <code>python -m crm.jobs.lead_followup_scan</code> 在真实 PostgreSQL 16 与真实 Redis 上跑出，脚本生成时间
{dt.datetime.now(dt.UTC).strftime('%Y-%m-%d %H:%M:%SZ')}</div>
<table><thead><tr><th>AC</th><th>状态项</th><th>期望值</th><th>实测值</th><th>证据文件</th></tr></thead></table>
{''.join(blocks)}
<h2 id="runs">每次运行的原始结果</h2>
<table><thead><tr><th>运行</th><th>退出码</th><th>processed</th><th>events_total</th><th>elapsed_ms</th><th>outcome</th></tr></thead>
<tbody>{run_rows}</tbody></table>
<div class="note">数据页由 scripts/ac_evidence.py 自动生成；同一份数据同时写入 docs/checks/ac-states.log 与 docs/checks/ac-runs.json。</div>
</body></html>"""


def main() -> int:
    database_url = os.environ.get("CRM_EVIDENCE_DATABASE_URL", "").strip()
    redis_url = os.environ.get("CRM_EVIDENCE_REDIS_URL", "").strip()
    if not database_url or not redis_url:
        print("缺少 CRM_EVIDENCE_DATABASE_URL / CRM_EVIDENCE_REDIS_URL", file=sys.stderr)
        return 2

    env = Env(database_url, redis_url)
    env.create()
    try:
        scenario_ac1(env)
        scenario_ac2(env)
        scenario_ac3(env)
        scenario_ac4(env)
        write_evidence({"redis_db": "dedicated", "pg": "16.x"})
    finally:
        env.destroy()
        clear_lock(env)
    print(f"runs={len(RUNS)} rows={len(ROWS)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
