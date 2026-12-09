"""把证据日志里的本机绝对路径换成相对路径，方便公开仓库阅读。

只处理 docs/checks/*.log 与 *.json 里的本机工作目录前缀，
不改动任何测试结论或数值。
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CHECKS = ROOT / "docs" / "checks"

PATTERNS = [
    (re.compile(re.escape(str(ROOT)) + r"[\\/]", re.IGNORECASE), ""),
    (re.compile(re.escape(str(ROOT)), re.IGNORECASE), "<repo>"),
    (re.compile(r"[A-Za-z]:\\AI[^\\]*\\ClawHunt-4\\[^\s\"']*", re.IGNORECASE), "<repo>"),
    (re.compile(r"[A-Za-z]:\\Users\\[^\\\s\"']+", re.IGNORECASE), "<home>"),
    (re.compile(re.escape(str(Path.home())), re.IGNORECASE), "<home>"),
]


def scrub(text: str) -> str:
    out = text
    for pattern, replacement in PATTERNS:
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
    print(f"files changed: {changed}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
