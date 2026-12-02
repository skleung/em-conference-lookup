#!/usr/bin/env python3
"""
Roll data/pgy_map.json forward one academic year (run each July).

PGY1→PGY2, PGY2→PGY3, PGY3→PGY4; PGY4s are dropped as graduates.
Anyone extending training must be re-added by hand with --keep SID [SID ...].
New interns don't need entries: unknown SIDs default to PGY1.

Usage: python scripts/advance_pgy_map.py --year AY27-28 [--keep S0123456]
"""

import argparse
import json
from pathlib import Path

PATH = Path(__file__).parent.parent / "data" / "pgy_map.json"
NEXT = {"PGY1": "PGY2", "PGY2": "PGY3", "PGY3": "PGY4"}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", required=True, help="New academic year label, e.g. AY27-28")
    ap.add_argument("--keep", nargs="*", default=[], help="PGY4 SIDs extending training (stay PGY4)")
    args = ap.parse_args()

    data = json.loads(PATH.read_text())
    old = data["levels"]
    new = {sid: NEXT[p] for sid, p in old.items() if p in NEXT}
    for sid in args.keep:
        new[sid] = "PGY4"
    graduated = [s for s, p in old.items() if p == "PGY4" and s not in args.keep]

    data["academicYear"] = args.year
    data["levels"] = dict(sorted(new.items()))
    PATH.write_text(json.dumps(data, indent=2) + "\n")
    print(f"Advanced {len(new)} residents to {args.year}; dropped {len(graduated)} graduating PGY4s.")


if __name__ == "__main__":
    main()
