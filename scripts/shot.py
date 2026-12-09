"""把 docs/evidence/ac-states.html 渲染成截图，供交付正文逐张引用。

用法：python scripts/shot.py
产物：docs/evidence/ac-states.png（整页）
      docs/evidence/ac-states-ac1.png / -ac2 / -ac3 / -ac4（按 AC 分区）
"""

from __future__ import annotations

import sys
from pathlib import Path

from playwright.sync_api import sync_playwright

ROOT = Path(__file__).resolve().parents[1]
EVIDENCE = ROOT / "docs" / "evidence"
PAGE = EVIDENCE / "ac-states.html"


def main() -> int:
    if not PAGE.exists():
        print(f"缺少数据页：{PAGE}（先跑 scripts/ac_evidence.py）", file=sys.stderr)
        return 2
    url = PAGE.as_uri()
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1000},
                                device_scale_factor=2)
        page.goto(url, wait_until="load")
        page.wait_for_timeout(400)
        page.screenshot(path=str(EVIDENCE / "ac-states.png"), full_page=True)

        for ac in ("ac1", "ac2", "ac3", "ac4"):
            section = page.query_selector(f"h2#{ac}")
            if section is None:
                continue
            table = section.evaluate_handle("el => el.nextElementSibling")
            table.as_element().screenshot(path=str(EVIDENCE / f"ac-states-{ac}.png"))
        title = page.title()
        rows = page.eval_on_selector_all("table tbody tr", "els => els.length")
        browser.close()
    print(f"title={title} tables_rows~={rows}")
    for path in sorted(EVIDENCE.glob("*.png")):
        print(f"{path.name} {path.stat().st_size} bytes")
    return 0


if __name__ == "__main__":
    sys.exit(main())
