"""一键跑证据：依赖自检 → 迁移证据 → 全量 pytest → 汇总。

用法（PowerShell）：
  $env:CRM_TEST_DATABASE_URL = "postgresql+psycopg://<user>:<password>@<host>:5433/<db>"
  $env:CRM_EVIDENCE_REDIS_URL = "redis://:<password>@<host>:6379/15"
  python scripts/run_checks.py

产物（docs/checks/）：
  migrate.log       迁移在真实 PG16 上的原始输出
  schema-after.log  迁移后的列/索引/约束
  pytest-full.log   全量用例原始输出
  summary.json      机器可读汇总
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "docs" / "checks"


def run(argv: list[str], log_name: str, env: dict[str, str]) -> tuple[int, str]:
    CHECKS.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        argv,
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    body = (result.stdout or "") + (result.stderr or "")
    (CHECKS / log_name).write_text(body, encoding="utf-8")
    print(f"=== {log_name} (exit {result.returncode}) ===")
    print(body[-2000:])
    return result.returncode, body


def main() -> int:
    db = (os.environ.get("CRM_TEST_DATABASE_URL") or "").strip()
    redis = (os.environ.get("CRM_EVIDENCE_REDIS_URL") or os.environ.get("CRM_TEST_REDIS_URL") or "").strip()
    if not db or not redis:
        print("缺少 CRM_TEST_DATABASE_URL / CRM_EVIDENCE_REDIS_URL", file=sys.stderr)
        return 2

    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT)
    env["PYTHONUTF8"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    env["CRM_TEST_DATABASE_URL"] = db
    env["CRM_TEST_REDIS_URL"] = redis
    env["CRM_DATABASE_URL"] = db

    summary: dict[str, object] = {}

    dep_code, dep_body = run(
        [sys.executable, "-c", "import sqlalchemy, alembic, psycopg, redis, pytest;"
                               "print('sqlalchemy', sqlalchemy.__version__);"
                               "print('alembic', alembic.__version__);"
                               "print('psycopg', psycopg.__version__);"
                               "print('redis', redis.__version__);"
                               "print('pytest', pytest.__version__)"],
        "dependencies.log", env,
    )
    summary["dependency_check_exit"] = dep_code
    summary["dependencies"] = dep_body.strip().splitlines()

    mig_code, _ = run([sys.executable, "scripts/migration_evidence.py"], "migrate.log", env)
    summary["migration_exit"] = mig_code

    # AC4 的性能数字由用例打印到 stdout，单独用 -s 跑一遍留原始输出
    perf_code, perf_body = run(
        [
            sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-q", "-s",
            "--timeout=600", "tests/test_ac4_perf.py",
        ],
        "ac4-perf.log", env,
    )
    summary["ac4_test_exit"] = perf_code
    perf_line = re.search(
        r"AC4_PERF processed=(\d+) events=(\d+) batches=(\d+) elapsed_ms=(\d+)", perf_body
    )
    if perf_line:
        summary["ac4_perf"] = {
            "processed": int(perf_line.group(1)),
            "events": int(perf_line.group(2)),
            "batches": int(perf_line.group(3)),
            "elapsed_ms": int(perf_line.group(4)),
        }

    pytest_code, pytest_body = run(
        [
            sys.executable, "-m", "pytest", "-p", "no:cacheprovider", "-v", "-rA",
            "--durations=10",
        ],
        "pytest-full.log", env,
    )
    summary["pytest_exit"] = pytest_code
    passed = re.search(r"(\d+) passed", pytest_body)
    failed = re.search(r"(\d+) failed", pytest_body)
    errors = re.search(r"(\d+) error", pytest_body)
    seconds = re.search(r"in ([0-9.]+)s", pytest_body)
    summary["pytest_passed"] = int(passed.group(1)) if passed else 0
    summary["pytest_failed"] = int(failed.group(1)) if failed else 0
    summary["pytest_errors"] = int(errors.group(1)) if errors else 0
    summary["pytest_seconds"] = float(seconds.group(1)) if seconds else None

    perf = re.search(r"AC4_PERF processed=(\d+) events=(\d+) batches=(\d+) elapsed_ms=(\d+)", pytest_body)
    if perf:
        summary["ac4_perf"] = {
            "processed": int(perf.group(1)),
            "events": int(perf.group(2)),
            "batches": int(perf.group(3)),
            "elapsed_ms": int(perf.group(4)),
        }

    # 先落一份原始汇总；随后脱敏（洗本机路径、连接串口令、IP）由 sanitize_logs.py 完成，
    # 它会把本次脱敏的退出码写回同一个 summary.json，让「日志已脱敏」本身也有证据。
    (CHECKS / "summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    sanitize_code, _ = run([sys.executable, "scripts/sanitize_logs.py"], "sanitize.log", env)
    summary["sanitize_exit"] = sanitize_code
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0 if (pytest_code == 0 and mig_code == 0 and sanitize_code == 0) else 1


if __name__ == "__main__":
    sys.exit(main())
