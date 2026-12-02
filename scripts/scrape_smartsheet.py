#!/usr/bin/env python3
"""
Scrapes the published Smartsheet URL using a headless Chromium browser,
extracts all cell data, and writes data/attendance.json.

Requires: pip install playwright && python -m playwright install chromium

Usage: python scripts/scrape_smartsheet.py [--url URL]
"""

import argparse
import asyncio
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from sheet_model import PUBLISHED_URL, build_dataset  # noqa: E402

ROOT = Path(__file__).parent.parent
OUT_PATH = ROOT / "data" / "attendance.json"


# ── DOM extraction JS ────────────────────────────────────────────────────────

EXTRACT_CELLS_JS = """() => {
    const cells = document.querySelectorAll('[data-client-index]');
    const result = {};
    for (const c of cells) {
        const idx = c.getAttribute('data-client-index');
        if (!idx || !idx.startsWith('rk:')) continue;
        if (result[idx]) continue;  // first occurrence wins (outer gridCell)
        result[idx] = c.innerText?.trim() ?? '';
    }
    return result;
}"""

EXTRACT_HEADERS_JS = """() => {
    const hdrs = document.querySelectorAll('.columnHeader:not(.iconColumn)');
    return Array.from(hdrs).map(h => h.innerText?.trim() ?? '');
}"""

SCROLL_GRID_JS = """(pos) => {
    const el = document.querySelector('.clsMC');
    if (el) { el.scrollTop = pos; return el.scrollHeight; }
    return 0;
}"""


# ── Core scraper ──────────────────────────────────────────────────────────────

async def scrape(url: str) -> dict:
    try:
        from playwright.async_api import async_playwright
    except ImportError:
        sys.exit("playwright is required: pip install playwright && "
                 "python -m playwright install chromium")

    print(f"Launching browser → {url}")
    async with async_playwright() as p:
        browser = await p.chromium.launch()
        # Wide viewport so every column renders without horizontal scrolling
        page = await browser.new_page(viewport={"width": 6000, "height": 1200})

        print("Loading page…")
        await page.goto(url, timeout=90_000, wait_until="domcontentloaded")
        await asyncio.sleep(10)
        try:
            await page.wait_for_load_state("networkidle", timeout=30_000)
        except Exception:
            pass
        await asyncio.sleep(3)

        headers: list[str] = await page.evaluate(EXTRACT_HEADERS_JS)
        print(f"Column headers found: {len(headers)}  first few: {headers[:6]}")

        # Scroll the grid vertically so every row gets rendered at least once
        cells: dict[str, str] = {}
        scroll_top = 0
        scroll_height = await page.evaluate(SCROLL_GRID_JS, 0)
        while scroll_top <= scroll_height:
            batch = await page.evaluate(EXTRACT_CELLS_JS)
            cells.update({k: v for k, v in batch.items() if k not in cells})
            scroll_top += 300
            scroll_height = await page.evaluate(SCROLL_GRID_JS, scroll_top)
            await asyncio.sleep(0.4)

        await browser.close()

    # cell index "rk:<row>:<col>" → rows[row][col]
    parsed: dict[int, dict[int, str]] = {}
    for idx_str, val in cells.items():
        m = re.match(r"rk:(\d+):(\d+)", idx_str)
        if m:
            parsed.setdefault(int(m.group(1)), {})[int(m.group(2))] = val

    col_idxs = sorted({ci for row in parsed.values() for ci in row})
    print(f"Captured {len(cells)} cells, {len(parsed)} rows, {len(col_idxs)} columns")
    if len(headers) != len(col_idxs):
        print(f"Warning: {len(headers)} headers but {len(col_idxs)} column indices — using positional mapping")

    rows = [[parsed[rk].get(ci, "") for ci in col_idxs] for rk in sorted(parsed)]
    return build_dataset(headers, rows)


def main():
    parser = argparse.ArgumentParser(description="Scrape Smartsheet published URL → attendance.json")
    parser.add_argument("--url", default=PUBLISHED_URL, help="Published Smartsheet URL")
    args = parser.parse_args()

    data = asyncio.run(scrape(args.url))

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(data, indent=2))
    print(f"Written {len(data['residents'])} residents, {len(data['sessions'])} sessions → {OUT_PATH}")


if __name__ == "__main__":
    main()
