"""
Shared model for the Resident Attendance View Smartsheet (AY26-27 layout).

Every data source (Playwright scraper, Smartsheet API, XLSX export) reduces the
sheet to a list of column titles plus a list of rows (one value per column, in
column order) and hands them to build_dataset(), so the parsing rules live in
one place.

Sheet layout (AY26-27):
  Fixed columns: Primary | SID | CONFERENCE HOURS MISSED | CONFERENCE HOURS TO DATE
                 | ASYN. HOURS | # OF FEEDBACK FORM SUBMITTED
  Then one column per conference, titled like "7/15/26 JC" or "8/19/26* RETREAT".
  Each conference cell holds the hours the resident MISSED at that session
  (0 = fully attended, blank = not entered yet); they sum to CONFERENCE HOURS MISSED.
  CONFERENCE HOURS TO DATE = hours offered so far − hours missed + async hours.

  Special rows:
    - "Last Updated:" in SID      → summary row: Primary = total possible hours,
                                     MISSED = last-updated date, TO DATE = conference
                                     hours offered so far, ASYN = async cap,
                                     FEEDBACK = "Requirement: N", session cols = max hours
    - "Policy" / "PGY1".."PGY4" in SID → allowable missed hours per PGY (MISSED column)
    - Resident rows: SID like S0123456

PGY level is not on the sheet. It comes from data/pgy_map.json (SID → PGY);
SIDs not in the map default to PGY1 (incoming interns).
"""

import json
import re
from datetime import date
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).parent.parent
PGY_MAP_PATH = ROOT / "data" / "pgy_map.json"

ACADEMIC_YEAR = "AY26-27"
PUBLISHED_URL = "https://app.smartsheet.com/b/publish?EQBCT=2ebeec4a42dc4e0486ac8b079cb6709c"

# Fallbacks if the sheet's policy/summary rows can't be read
DEFAULT_ALLOWABLE_MISSED = {"PGY1": 54, "PGY2": 86, "PGY3": 59, "PGY4": 50}
DEFAULT_MAX_ASYNC = 18.0
DEFAULT_FEEDBACK_REQUIRED = 48

NAME_COL = "Primary"
SID_COL = "SID"
MISSED_COL = "CONFERENCE HOURS MISSED"
CONF_COL = "CONFERENCE HOURS TO DATE"
ASYNC_COL = "ASYN. HOURS"
FEEDBACK_COL = "# OF FEEDBACK FORM SUBMITTED"
FIXED_COLS = [NAME_COL, SID_COL, MISSED_COL, CONF_COL, ASYNC_COL, FEEDBACK_COL]

SID_RE = re.compile(r"^S\d{7}$")
PGY_RE = re.compile(r"^PGY[1-4]$")
LEAVE_LABELS = {"Vacation", "LOA", "A. Elective", "A.Elective"}


# ── Value helpers ────────────────────────────────────────────────────────────

def as_str(v) -> str:
    return "" if v is None else str(v).strip()


def as_float(v, default: float = 0.0) -> float:
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(as_str(v).replace(",", ""))
    except ValueError:
        return default


def parse_any_date(v) -> Optional[date]:
    """Accepts date/datetime objects, 'M/D/YY', 'M/D/YYYY', or ISO strings."""
    if hasattr(v, "year") and hasattr(v, "month"):
        return date(v.year, v.month, v.day)
    s = as_str(v)
    if not s:
        return None
    token = s.split()[0].replace("*", "")
    if "/" in token:
        try:
            m, d, y = (int(p) for p in token.split("/"))
            return date(y + 2000 if y < 100 else y, m, d)
        except ValueError:
            return None
    try:
        return date.fromisoformat(token[:10])
    except ValueError:
        return None


def parse_session_tag(raw: str) -> str:
    parts = as_str(raw).replace("*", "").split(None, 1)
    return parts[1].strip() if len(parts) > 1 else ""


def normalize_session_value(v):
    """Hours MISSED at that session as float (0 = fully attended); labels (Vacation, LOA, …)
    stay strings; blank → None (not entered yet)."""
    if v is None:
        return None
    if isinstance(v, (int, float)):
        return float(v)
    s = as_str(v)
    if s == "":
        return None
    try:
        return float(s)
    except ValueError:
        return s


def load_pgy_map(path: Path = PGY_MAP_PATH) -> dict:
    if not path.exists():
        return {}
    return json.loads(path.read_text()).get("levels", {})


# ── Builder ──────────────────────────────────────────────────────────────────

def _col_index(headers: list, name: str) -> Optional[int]:
    norm = [as_str(h).upper() for h in headers]
    target = name.upper()
    if target in norm:
        return norm.index(target)
    for i, h in enumerate(norm):  # tolerate small suffix changes
        if h.startswith(target):
            return i
    return None


def build_dataset(headers: list, rows: list, pgy_map: Optional[dict] = None) -> dict:
    if pgy_map is None:
        pgy_map = load_pgy_map()

    idx = {name: _col_index(headers, name) for name in FIXED_COLS}
    missing = [n for n, i in idx.items() if i is None]
    if missing:
        raise ValueError(f"Sheet is missing expected columns: {missing}. Headers: {headers[:8]}")

    def cell(row, name):
        i = idx[name]
        return row[i] if i < len(row) else None

    # Session columns: everything after the fixed columns whose title parses as a date
    last_fixed = max(idx.values())
    session_cols = []
    for ci in range(last_fixed + 1, len(headers)):
        title = as_str(headers[ci])
        dt = parse_any_date(title)
        if dt is None:
            continue
        session_cols.append({
            "ci": ci,
            "date": dt.isoformat(),
            "label": title.replace("*", "").strip(),
            "tag": parse_session_tag(title),
            "maxHours": 0.0,
        })

    last_updated = ""
    total_possible = 0.0
    conf_offered = 0.0
    max_async = DEFAULT_MAX_ASYNC
    feedback_required = DEFAULT_FEEDBACK_REQUIRED
    allowable = {}
    residents = []
    defaulted_pgy = []

    for row in rows:
        sid = as_str(cell(row, SID_COL))

        if sid.lower().startswith("last updated"):
            lu = parse_any_date(cell(row, MISSED_COL))
            last_updated = lu.isoformat() if lu else as_str(cell(row, MISSED_COL))
            total_possible = as_float(cell(row, NAME_COL))
            conf_offered = as_float(cell(row, CONF_COL))
            max_async = as_float(cell(row, ASYNC_COL), DEFAULT_MAX_ASYNC) or DEFAULT_MAX_ASYNC
            m = re.search(r"(\d+)", as_str(cell(row, FEEDBACK_COL)))
            if m:
                feedback_required = int(m.group(1))
            for s in session_cols:
                s["maxHours"] = as_float(row[s["ci"]] if s["ci"] < len(row) else None)
            continue

        if PGY_RE.match(sid):
            val = cell(row, MISSED_COL)
            if as_str(val):
                allowable[sid] = as_float(val)
            continue

        if not SID_RE.match(sid):
            continue  # blank rows, "Policy" header, etc.

        pgy = pgy_map.get(sid)
        if pgy is None:
            pgy = "PGY1"
            defaulted_pgy.append(sid)

        residents.append({
            "sid": sid,
            "pgyLevel": pgy,
            "missedHours": as_float(cell(row, MISSED_COL)),
            "conferenceHours": as_float(cell(row, CONF_COL)),
            "asyncHours": as_float(cell(row, ASYNC_COL)),
            "feedbackForms": int(as_float(cell(row, FEEDBACK_COL))),
            "sessions": [normalize_session_value(row[s["ci"]] if s["ci"] < len(row) else None)
                         for s in session_cols],
        })

    for pgy, hrs in DEFAULT_ALLOWABLE_MISSED.items():
        allowable.setdefault(pgy, hrs)
    # Keep ints tidy in JSON (54 not 54.0)
    allowable = {k: (int(v) if float(v).is_integer() else v) for k, v in sorted(allowable.items())}

    if defaulted_pgy:
        print(f"Note: {len(defaulted_pgy)} SIDs not in pgy_map.json, defaulted to PGY1: {defaulted_pgy}")

    residents.sort(key=lambda r: r["sid"])
    return {
        "lastUpdated": last_updated,
        "academicYear": ACADEMIC_YEAR,
        "sourceUrl": PUBLISHED_URL,
        "maxAsyncHours": max_async,
        "totalPossibleHours": total_possible,
        "conferenceHoursOffered": conf_offered,
        "allowableMissedHours": allowable,
        "feedbackFormsRequired": feedback_required,
        "sessionValues": "missedHours",
        "sessions": [{k: v for k, v in s.items() if k != "ci"} for s in session_cols],
        "residents": residents,
    }
