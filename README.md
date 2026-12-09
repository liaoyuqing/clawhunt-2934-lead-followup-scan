# 线索跟进超时扫描任务：分级超时事件与防重复发送

某会员制商业空间平台 CRM 核心对象子域的一个后台作业：每 5 分钟由部署方调度器调用一次，
把已逾期未跟进的线索按 L1/L2/L3 分级写入通用事件发件箱，并保证同一逾期窗口内每级只发一次。
通知的实际投递由消费发件箱的模块负责，本作业只产生事件。

- 入口：`python -m crm.jobs.lead_followup_scan`
- 技术栈：Python 3.11+ / SQLAlchemy 2 / Alembic / PostgreSQL 16 / Redis 7
- 无 HTTP 面：本单是一个扫描作业，没有对外 API，因此不引入 FastAPI/uvicorn。

## 1. 依赖与运行环境

| 组件 | 版本（实测） | 用途 |
| --- | --- | --- |
| Python | 3.11.16 | 运行时 |
| SQLAlchemy | 2.1.10 | ORM / 条件更新与游标分页 |
| Alembic | 1.20.1 | 四项迁移 |
| psycopg | 3.3.9 | PostgreSQL 驱动 |
| redis-py | 6.4.0 | 分布式锁 |
| PostgreSQL | 16.16（真连） | 线索表与发件箱（迁移在 16 上真跑；本单不用 pgvector） |
| Redis | 7.2.14 | 锁 `crm:lock:lead_followup_scan` |

安装：

```bash
python -m venv .venv
.venv/Scripts/pip install -r requirements.txt        # Windows
.venv/Scripts/pip install -r requirements-dev.txt    # 跑测试需要
```

启动（所有配置只从环境变量读，见 `crm/config.py`）：

```bash
export CRM_DATABASE_URL="postgresql+psycopg://<db-user>:<db-password>@<db-host>:5433/<db-name>"
export CRM_REDIS_URL="redis://:<redis-password>@<redis-host>:6379/<redis-db>"
export CRM_LEAD_OVERDUE_L2_HOURS=24     # 可选，默认 24
export CRM_LEAD_OVERDUE_L3_HOURS=72     # 可选，默认 72
python -m alembic upgrade head          # 先跑迁移
python -m crm.jobs.lead_followup_scan   # 单次扫描，调度器每 5 分钟调一次
```

**尖括号内为待填示例值**（`<db-user>`、`<db-password>`、`<db-host>`、`<db-name>`、`<redis-password>`）；
真实凭据由部署环境通过环境变量注入，不写入仓库、日志或本文档。

预期输出：stdout 只打印**一行 JSON**，形如
`{"batches":1,"elapsed_ms":41,"event":"crm.lead.followup_scan","events":{"L1":3,"L2":0,"L3":0},"events_total":3,"outcome":"completed","processed":3,"scanned":3,"skipped":0,"thresholds":{"l2_minutes":1440,"l3_minutes":4320}}`。
拿不到锁时输出 `"outcome":"locked"` 并以退出码 0 结束（不是失败，避免调度器误判）。

可选变量：`CRM_SCAN_BATCH_SIZE`（默认 500）、`CRM_SCAN_LOCK_TTL_SECONDS`（默认 240）、`CRM_SCAN_LOCK_KEY`（默认 `crm:lock:lead_followup_scan`）。

调度配置不在本单范围：仓库不含 cron/k8s CronJob 定义，部署方用现成调度器每 5 分钟调一次即可。

## 2. 分级规则

`overdue_minutes = floor((now - follow_up_due_at) / 60)`，布尔按「不足」语义：

| 条件 | 等级 |
| --- | --- |
| `overdue_minutes < L2_HOURS × 60` | L1 |
| `< L3_HOURS × 60` | L2 |
| 其余 | L3 |

默认 24h / 72h 下的边界（测试 `tests/test_overdue.py` 全覆盖）：

| 逾期 | 等级 | 说明 |
| --- | --- | --- |
| 30 分钟 | L1 | |
| 23h59m | L1 | 差 1 分钟不到 L2 |
| 24h00m | L2 | 恰好 24h 归 L2 |
| 30h00m | L2 | |
| 71h59m | L2 | |
| 72h00m | L3 | 恰好 72h 归 L3 |
| 80h00m | L3 | |

## 3. 防重复：`overdue_level_notified` 记录已发等级 + 线索 service 清空

去重真相源是线索表的**一列**（迁移 `20261209_0002`）：

| 列 | 类型 | 含义 |
| --- | --- | --- |
| `overdue_level_notified` | smallint NULL，CHECK IN (1,2,3) | 本跟进时限内已发到哪一级；NULL = 本时限内还没发过 |

**主路径：跟进时限被顺延或重置时，由线索 service 清空这一列。**
`crm/leads/service.py` 提供三个显式入口，把「改写 due」与「清空去重列」放在同一条 UPDATE 里，
落库后不存在「due 变了、等级列还留着旧值」的中间态：

| 函数 | 行为 |
| --- | --- |
| `reschedule_follow_up(session, lead_ids, new_due_at)` | 顺延/重置跟进时限：改 `follow_up_due_at` + 清空等级列 |
| `reset_follow_up(session, lead_ids)` | 线索回到待首次跟进：`follow_up_due_at` 与等级列一起置空 |
| `reset_overdue_notified(session, lead_ids)` | 只清空等级列、不动时限（如改派负责人） |

因此线索被顺延到新时限后，下一次扫描从 L1 重新计发。

**扫描侧判据**：每批先做一次条件更新，只有真正推进了列值的线索才写事件：

```sql
UPDATE crm_lead SET overdue_level_notified = :level, updated_at = now()
WHERE crm_lead.id = :lead_id
  AND (overdue_level_notified IS NULL      -- 本时限内还没发过
    OR overdue_level_notified < :level)    -- 等级升高
RETURNING id;
```

条件不满足 → 0 行返回 → 不写事件。同一线索连跑 3 次只有 1 条 L1；升到 L2 时（1 < 2）再发 1 条。

### 3.1 恰好一次：靠单事务，不靠幂等键

`_claim_levels` 的条件 UPDATE 与随后的事件 `INSERT` 由调用方在**同一个 `session.commit()`** 里提交
（`crm/jobs/scan.py` 的 `scan_once` 每批一次提交）。中途崩溃时整个事务回滚：

- 列值回到旧值（还是 NULL 或原来的等级），
- 事件一并消失，

因此重跑时判定照旧命中、仍然只写一条。**不需要幂等键、不需要第二列、不需要让 due 参与比较**。
这条路径由 `tests/test_ac2_dedup.py::test_crash_inside_the_transaction_rolls_back_both` 实测：
让事件 INSERT 抛异常，断言回滚后列仍是 NULL、事件 0 条；再正常跑一次，列变 1、事件恰好 1 条。

每批一个事务，中途失败只丢当前批，已提交的批保留且不会重发。

**关于「重置回同一时限」**：service 清空 `overdue_level_notified` 就代表进入新窗口，
新窗口第一条事件只能是 L1——这是**预期行为**，不是重复
（`tests/test_ac2_dedup.py::test_reset_to_the_same_due_still_emits_l1` 断言再发一条 L1）。

回归用例（`tests/test_ac2_dedup.py`，12 个）：

| 用例 | 验证点 |
| --- | --- |
| `test_ac2_three_runs_single_event_then_escalate` | 同一时限连跑 3 次只有 1 条；升 L2 再 1 条；升 L3 再 1 条 |
| `test_crash_inside_the_transaction_rolls_back_both` | 写事件前崩溃 → 列与事件一起回滚；重跑恰好 1 条 |
| `test_reset_to_the_same_due_still_emits_l1` | 重置回同一时刻 → 新窗口 → 再发一条 L1（预期） |
| `test_ac2_reset_overdue_notified_keeps_due` | 只清列不改 due：清空即新窗口，再发一条 L1 |
| `test_ac2_reschedule_makes_next_period_start_from_l1` | 顺延到新时限后从 L1 重新计发 |
| `test_ac2_reschedule_clears_notified_column` | 顺延与清列在同一条 UPDATE 里 |
| `test_ac2_reset_follow_up_clears_due_too` | 重置到待首次跟进后不再产生事件 |
| `test_ac2_same_period_dedup_survives_due_column_echo` | due 原值回写不误发 |
| `test_ac2_clock_rollback_does_not_lower_notified_level` | 时间回拨不会把已发等级改低、不重复发 |
| `test_ac2_mixed_batch_partial_escalation` | 一批里只有需要升级的线索产生事件 |
| `test_ac2_repeat_runs_at_l2_do_not_repeat` | 已在 L2 再跑两次仍然只有 1 条 |

这道数据库级条件更新比 Redis 锁更可靠：即使锁失效、两个实例同时跑，也只有一次 UPDATE 能 RETURNING 到行。
（`tests/test_ac3_lock.py::test_ac3_concurrent_scans_never_duplicate_events` 绕过锁直接并发验证。）

## 4. 事件发件箱

平台若已提供通用事件发件箱，把 `crm/jobs/scan.py` 里的写入目标换成平台表即可，事件契约不变；
**本仓库在平台未提供时新建 `crm_outbox`**（迁移 `20261209_0003`）：

| 列 | 类型 | 说明 |
| --- | --- | --- |
| id | uuid PK | `gen_random_uuid()` |
| org_id | uuid NOT NULL | 租户 |
| event_type | varchar(64) | 固定 `crm.lead.followup_overdue` |
| payload | jsonb | 见下 |
| created_at | timestamptz | 默认 `now()` |
| published_at | timestamptz NULL | NULL = 待投递，消费者取走后回填 |

索引 `ix_crm_outbox_pending (published_at, created_at)` 供消费者取未投递事件；`ix_crm_outbox_type_created` 供按类型回溯。

payload 字段（`tests/test_ac1_levels.py::test_ac1_payload_fields_complete` 断言字段集合）：

```json
{
  "lead_id": "uuid",
  "owner_user_id": "uuid 或 null",
  "follow_up_due_at": "2026-12-09T10:30:00Z",
  "overdue_minutes": 1800,
  "overdue_level": 2
}
```

**对接点**：本作业只写事件，不发通知。消费方按 `published_at IS NULL` 轮询（或接平台的派发器），
投递成功后把 `published_at` 置为当前时间。若走平台通用发件箱，需要把上面这张表的字段映射到平台表并改一处写入。

## 5. 并发锁

`SET crm:lock:lead_followup_scan <token> NX PX 240000`（TTL 4 分钟）。
拿不到 → 记一行 `skip_locked` 日志、输出 `"outcome":"locked"` 的 JSON、**退出码 0**。
释放用 Lua 比较 token 后 DEL，避免误删他人的锁。锁异常过期而任务未跑完时，下一轮会重入，
此时靠上面的条件更新兜底，不会重复发。

## 6. 分批与性能

按 `(follow_up_due_at, id)` 复合游标分页（`WHERE due > :last_due OR (due = :last_due AND id > :last_id)`），
每批 500 条，批内一次条件 UPDATE + 一次多行 INSERT，批末提交。索引 `ix_crm_lead_scan`
（`(status, follow_up_due_at, id) WHERE deleted_at IS NULL AND follow_up_due_at IS NOT NULL`）覆盖过滤与排序。

**1 万条实测**（真实 PostgreSQL 16.16 + 真实 Redis 7.2.14）：

| 指标 | 实测 | 预算 |
| --- | --- | --- |
| 处理条数 | 10000 | 10000 |
| 事件条数 | 10000 | 10000 |
| 批次数 | 20 | 500/批 |
| 单次运行耗时 | **11421 ms**（AC 证据脚本内输出）；另跑 11194（全量 pytest 内）与 9397（`ac4-perf.log`），最慢占预算 19% | < 60000 ms |

原始输出（`docs/checks/ac4-perf.log`、`docs/checks/summary.json` 的 `ac4_perf`）：
```
AC4_PERF processed=10000 events=10000 batches=20 elapsed_ms=9397
```

## 7. 测试

需要两个真实服务（本单要求，不使用 fakeredis）：

```bash
export CRM_TEST_DATABASE_URL="postgresql+psycopg://<db-user>:<db-password>@<db-host>:5433/<db-name>"  # 空库，用例自建 schema
export CRM_TEST_REDIS_URL="redis://:<redis-password>@<redis-host>:6379/<redis-db>"                     # 真实 Redis
.venv/Scripts/python -m pytest -v
```

每个用例建独立 schema `t_crm_<hex>`，跑真实 Alembic 迁移，结束 `DROP SCHEMA ... CASCADE`；Redis 只用 `crm-test:` 前缀与锁键，用例结束清理。

| 用例文件 | 覆盖 | 预期 |
| --- | --- | --- |
| `tests/test_overdue.py` | 分级纯函数、10 个边界点、非法阈值、payload 契约 | 全部 passed |
| `tests/test_ac1_levels.py` | AC1 三档 + 24h/72h 两个边界、状态白名单、未到期、软删、payload 完整 | 全部 passed |
| `tests/test_ac2_dedup.py` | AC2 连跑 3 次只 1 条、升 L2/L3 各再 1 条、service 顺延/重置后从 L1 重发、**重置回上一次发事件时的同一个值进入新窗口再发 1 条 L1**、**事务中途崩溃回滚后重跑恰好 1 条**、due 原值回写不误判、时间回拨不降级、混合批 | 全部 passed |
| `tests/test_ac3_lock.py` | AC3 抢锁、TTL、Lua 释放、过期重取、双进程抢锁、绕过锁并发不重发 | 全部 passed |
| `tests/test_ac4_perf.py` | AC4 1 万条耗时 < 60s、第二轮幂等 | 全部 passed（标记 slow） |
| `tests/test_scan_paging.py` | 1201 条跨三批不重不漏、相同 due 的复合游标、升序、参数校验、空库 | 全部 passed |
| `tests/test_job_entry.py` | 入口退出码 0/2、锁被占不处理、一行 JSON、配置校验 | 全部 passed |
| `tests/test_reverse_control.py` | 反向对照：打坏去重闸门/锁/边界后断言会变红 | 全部 passed |

完整实测：**73 passed、退出码 0、158.63 s**，原始输出见 `docs/checks/pytest-full.log`（`docs/checks/summary.json` 为机器可读汇总）。
`CRM_TEST_DATABASE_URL` / `CRM_TEST_REDIS_URL` 必须指向**空的测试库与真实 Redis 实例**（用例自建 schema，不使用 fakeredis）。
Windows 下 `pip install -r requirements-dev.txt` 可直接跑通：两个 requirements 文件只含 ASCII 注释，不会触发 GBK 解码错误。

AC3 的双实例证据由 `scripts/ac_evidence.py` 现场跑：先启动实例 A，轮询到锁键出现后立刻启动实例 B，
两个进程各自的 stdout 与退出码都原样记进 `docs/checks/ac-runs.json`。

## 8. 证据目录

| 路径 | 内容 |
| --- | --- |
| `docs/checks/ac-states.log` | 机器可读：AC / 状态项 / 期望值 / 实测值 / 证据文件 |
| `docs/checks/ac-runs.json` | 每次真实运行的 stdout 行、退出码、汇总 |
| `docs/checks/pytest-full.log` | 全量 pytest 原始输出 |
| `docs/checks/alembic-upgrade.log` | 迁移在 PG16 上的 upgrade/downgrade/upgrade 原始输出 |
| `docs/checks/schema-after.log` | 迁移后的列、索引、约束清单（含 `overdue_level_notified` 与 `crm_outbox` 的列/索引） |
| `docs/checks/offline-dedup.log` | `scripts/offline_dedup_demo.py` 的原始输出（纯标准库、不连库的离线自验） |
| `docs/checks/summary.json` | 机器可读汇总（通过数、退出码、耗时、脱敏退出码） |
| `docs/checks/sanitize.log` | 日志脱敏（本机路径、连接串口令、IP → 待填示例值）的原始输出 |
| `docs/checks/anon-access.log` | 匿名（无凭据）读取仓库页 / raw / codeload 的 HTTP 状态实测 |
| `docs/evidence/ac-states.png` | AC 实测数据页整页截图 |
| `docs/evidence/ac-states-ac1.png` | AC1 区块截图（三档事件各 1 条，payload 分钟数 30/1800/4800） |
| `docs/evidence/ac-states-ac2.png` | AC2 区块截图（总数 1 → 2 → 2，`overdue_level_notified`=2，含 service 清空后补发 L1 与绕过 service 的兜底行） |
| `docs/evidence/ac-states-ac3.png` | AC3 区块截图（completed/locked、退出码 0/0、事件 20000、TTL 239966ms） |
| `docs/evidence/ac-states-ac4.png` | AC4 区块截图（processed 10000、elapsed 11421ms、退出码 0） |

重新生成：

```bash
python scripts/migration_evidence.py   # 迁移与结构证据
python scripts/offline_dedup_demo.py   # 离线自验：只依赖标准库
python scripts/run_checks.py           # pytest 与汇总（末尾自动跑脱敏）
python scripts/ac_evidence.py          # AC 逐条运行 + 数据页
python scripts/shot.py                 # 数据页截图
```

## 9. 交付说明与边界

- 全部测试数据为虚构：org/owner 用固定 UUID，线索无任何真实企业或个人信息。
- 迁移含三支：`20261209_0001` 是平台既有 `crm_lead` 基线，**本单不假设空库**——
  全新环境 `alembic upgrade head` 一次到位；若目标库已存在 `crm_lead`，运维先
  `alembic stamp 20261209_0001` 把基线标记为已完成，再 `upgrade head` 只执行本单的 `0002`→`0003`。
  **本单新增的是 `20261209_0002`（`overdue_level_notified` + 扫描索引）与 `20261209_0003`（`crm_outbox`）**。
- 密钥只从环境变量读；仓库内不含任何凭据，`alembic.ini` 不写连接串。
- 本单只产生事件，通知的实际发送由其它模块消费发件箱完成。
