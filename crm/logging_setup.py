"""结构化日志：任务结束输出一行 JSON 到 stdout，同时走 logger。"""

from __future__ import annotations

import json
import logging
import sys
from typing import Any

LOGGER_NAME = "crm.jobs.lead_followup_scan"


def configure(level: str = "INFO") -> logging.Logger:
    logger = logging.getLogger(LOGGER_NAME)
    logger.setLevel(level)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stderr)
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        logger.addHandler(handler)
    logger.propagate = False
    return logger


def emit_summary(logger: logging.Logger, summary: dict[str, Any]) -> None:
    """把汇总对象序列化成单行 JSON 打到 stdout（调度器按行采集）。"""
    line = json.dumps(summary, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    logger.info("scan_summary %s", line)
    sys.stdout.write(line + "\n")
    sys.stdout.flush()
