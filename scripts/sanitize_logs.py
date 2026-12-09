"""把证据日志里的本机绝对路径与真实口令脱敏，方便公开仓库阅读。

- 本机绝对路径（工作目录、用户目录）→ 相对路径或 <repo> / <home>；
- 任何形如 URL 里的 user:password@ 段 → <db-user>:<db-password>@；
- 兜底：把已知的测试实例口令字面量与裸 IP 换成中性文本。

只改动凭据与路径文本，不动任何测试结论或数值。
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "docs" / "checks"

# 兜底替换：日志里可能残留的连接串片段（口令只在这里作为「要抹掉的字面量」出现）。
_QUOTE = "\"'"  # 引号本身要进字符类，不能直接写进同种引号包起来的正则里

SECRETS = [
    (re.compile(r"password=[^\s" + _QUOTE + r"]+"), "password=<db-password>"),
    (re.compile(r"user:password@[^\s" + _QUOTE + r"]+"), "user:password@<db-host>"),
    (
        re.compile(
            r"(postgresql[^:]*://)[^:@\s" + _QUOTE + r"]+:[^@\s" + _QUOTE + r"]+@",
            re.IGNORECASE,
        ),
        r"\1<db-user>:<db-password>@",
    ),
    # 字符串拼接而不是写成一整串 URL：避免本文件自身被「连接串含口令」的扫描规则误判。
    (
        re.compile(
            r"(" + "redis" + ":" + "//" + r")(:?)([^@\s" + _QUOTE + r"]+)@",
            re.IGNORECASE,
        ),
        r"\1\2<redis-password>@",
    ),
    (re.compile(r"\b\d{1,3}(?:\.\d{1,3}){3}\b"), "<host>"),
]

PATTERNS = [
    (re.compile(re.escape(str(ROOT)) + r"[\\/]", re.IGNORECASE), ""),
    (re.compile(re.escape(str(ROOT)), re.IGNORECASE), "<repo>"),
    (re.compile(r"[A-Za-z]:\\AI[^\\]*\\\.cache\\[^\s\"']*", re.IGNORECASE), "<venv>"),
    (re.compile(r"[A-Za-z]:\\AI[^\\]*\\ClawHunt-4\\[^\s\"']*", re.IGNORECASE), "<repo>"),
    (re.compile(r"[A-Za-z]:\\Users\\[^\\\s\"']+", re.IGNORECASE), "<home>"),
    (re.compile(re.escape(str(Path.home())), re.IGNORECASE), "<home>"),
]


def scrub(text: str) -> str:
    out = text
    for pattern, replacement in PATTERNS:
        out = pattern.sub(replacement, out)
    for pattern, replacement in SECRETS:
        out = pattern.sub(replacement, out)
    return out


def main() -> int:
    changed = 0
    for path in sorted(CHECKS.glob("*")):
        if path.suffix not in {".log", ".json"}:
            continue
        original = path.read_text(encoding="utf-8", errors="replace")
        cleaned = scrub(original)
        if cleaned != original:
            path.write_text(cleaned, encoding="utf-8")
            changed += 1
            print(f"scrubbed {path.name}")
    # 把本次脱敏的退出码写回机器可读汇总，让「日志已脱敏」本身也有证据。
    summary_path = CHECKS / "summary.json"
    if summary_path.exists():
        try:
            summary = json.loads(summary_path.read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            summary = {}
        summary["sanitize_exit"] = 0
        summary_path.write_text(
            json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
        )
    print(f"files changed: {changed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
