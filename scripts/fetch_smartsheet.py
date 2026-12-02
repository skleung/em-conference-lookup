#!/usr/bin/env python3
"""
Generates data/attendance.json from either:
  --from-xlsx  : parses an exported XLSX of the sheet (manual fallback)
  (default)    : fetches from the Smartsheet API using env vars
                 SMARTSHEET_API_KEY and SMARTSHEET_SHEET_ID

Parsing rules live in scripts/sheet_model.py (shared with the Playwright scraper).
"""

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Optional

sys.path.insert(0, str(Path(__file__).parent))
from sheet_model import build_dataset  # noqa: E402

ROOT = Path(__file__).parent.parent
DEFAULT_XLSX_PATH = ROOT / "data" / "source.xlsx"
OUT_PATH = ROOT / "data" / "attendance.json"


def from_xlsx(xlsx_path: Optional[Path] = None) -> dict:
    try:
        import openpyxl
    except ImportError:
        sys.exit("openpyxl is required: pip install openpyxl")

    path = xlsx_path or DEFAULT_XLSX_PATH
    if not path.exists():
        sys.exit(f"XLSX file not found: {path}")
    ws = openpyxl.load_workbook(str(path), data_only=True).active
    rows = [list(r) for r in ws.iter_rows(values_only=True)]
    headers = ["" if h is None else str(h) for h in rows[0]]
    return build_dataset(headers, rows[1:])


def from_api() -> dict:
    import urllib.request

    api_key = os.environ.get("SMARTSHEET_API_KEY", "").strip()
    sheet_id = os.environ.get("SMARTSHEET_SHEET_ID", "").strip()
    if not api_key or not sheet_id:
        sys.exit("Set SMARTSHEET_API_KEY and SMARTSHEET_SHEET_ID environment variables.")

    req = urllib.request.Request(
        f"https://api.smartsheet.com/2.0/sheets/{sheet_id}",
        headers={"Authorization": f"Bearer {api_key}"},
    )
    with urllib.request.urlopen(req) as resp:
        sheet = json.loads(resp.read())

    columns = sheet.get("columns", [])
    headers = [c.get("title", "") for c in columns]
    col_pos = {c["id"]: i for i, c in enumerate(columns)}

    rows = []
    for api_row in sheet.get("rows", []):
        row = [None] * len(columns)
        for cell in api_row.get("cells", []):
            i = col_pos.get(cell.get("columnId"))
            if i is not None:
                row[i] = cell.get("value", cell.get("displayValue"))
        rows.append(row)
    return build_dataset(headers, rows)


def main():
    parser = argparse.ArgumentParser(description="Generate attendance.json")
    parser.add_argument("--from-xlsx", action="store_true", help="Parse an XLSX export instead of the API")
    parser.add_argument("--xlsx-path", type=Path, default=None, help=f"XLSX path (default: {DEFAULT_XLSX_PATH})")
    args = parser.parse_args()

    if args.from_xlsx or args.xlsx_path:
        print(f"Mode: XLSX ({args.xlsx_path or DEFAULT_XLSX_PATH})")
        data = from_xlsx(args.xlsx_path)
    else:
        print("Mode: Smartsheet API")
        data = from_api()

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(data, indent=2))
    print(f"Written {len(data['residents'])} residents, {len(data['sessions'])} sessions → {OUT_PATH}")


if __name__ == "__main__":
    main()
