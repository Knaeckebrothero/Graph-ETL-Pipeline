#!/usr/bin/env python3
"""Draw the held-out units that are coded by hand before any draft of their statements exists.

The comparison of a drafted answer key with a hand-coded one (decision on a language model as judge, amended
10 December 2026) counts only on units the author codes first, without having seen a draft of them. This script
fixes which units those are. Their statements are drafted only after the hand coding is done.

    .venv/bin/python experiments/sample/draw_blind_subset.py            # draw and write frozen/blind_subset.csv
    .venv/bin/python experiments/sample/draw_blind_subset.py --check    # draw again and compare with the file

The rule (13 December 2026):

  1. Pool: the held-out units of the frozen manifest, without the units of design/sizing_units.csv. Statements of
     those were drafted for the sizing of the sample (6 and 7 December 2026) and the author has read the drafts.
  2. A fixed number per modality stratum: free text 12, tabular-categorical 4, numeric tabular 4, catalogue 4.
     Every stratum has a floor of four; the eight further units go to free text, the largest stratum and the one
     whose statements vary most. The comparison counts statements, and a unit of a table stratum holds about three
     times as many as a free-text unit.
  3. Within a stratum the units are taken in the order of frozen/run_order.csv: the SHA-256 of the manifest's hash
     and the unit id, ascending. Nobody picks a number.
  4. A source gives at most two units in free text and at most one in the two table strata; a unit whose source has
     reached that number is passed over. The catalogue stratum has one source and no such limit.

The draw is made once. The script refuses to replace a file that differs from what the rule gives.
The subset is not a miniature of the sample: results on it are reported per stratum, not pooled.
"""

from __future__ import annotations

import argparse
import csv
import io
import sys
from collections import Counter
from pathlib import Path

from run_order import MANIFEST, RUN_ORDER, manifest_hash, run_order, text_of as run_order_text

HERE = Path(__file__).resolve().parent
SIZING = HERE / "design" / "sizing_units.csv"
SCREEN = HERE / "design" / "federal_screen.csv"
DATED = HERE / "design" / "dated_units.csv"
SUBSET = HERE / "frozen" / "blind_subset.csv"

UNITS_PER_STRATUM = {"free text": 12, "tabular-categorical": 4, "numeric tabular": 4, "catalogue": 4}
MOST_PER_SOURCE = {"free text": 2, "tabular-categorical": 1, "numeric tabular": 1, "catalogue": None}
FIELDS = ("draw_position", "unit_id", "source_id", "locator", "stratum", "jurisdiction", "run_position", "unit_sha256",
          "earlier_note", "manifest_sha256")


def ids_of(path: Path, keep=lambda row: True) -> set[str]:
    with path.open(encoding="utf-8", newline="") as handle:
        return {row["unit_id"] for row in csv.DictReader(handle) if keep(row)}


def draw() -> tuple[list[dict], dict]:
    order = run_order()
    if not RUN_ORDER.is_file() or RUN_ORDER.read_text(encoding="utf-8") != run_order_text(order):
        raise SystemExit(f"{RUN_ORDER} is not the run order of {MANIFEST}")
    with MANIFEST.open(encoding="utf-8", newline="") as handle:
        manifest = {row["unit_id"]: row for row in csv.DictReader(handle)}
    seen = ids_of(SIZING)
    # A one-line note on the unit exists in a design file of the held-out draw (why a federal section is in the
    # sample, which date a unit holds). It is no draft of statements; the column records that it exists.
    noted = {**{u: "dated list" for u in ids_of(DATED)},
             **{u: "federal screen" for u in ids_of(SCREEN, lambda row: row["decision"] == "in")}}

    taken: list[dict] = []
    per_stratum: Counter = Counter()
    per_source: Counter = Counter()
    passed_over: Counter = Counter()
    pool: Counter = Counter()
    for row in order:
        if row["bucket"] != "held-out" or row["unit_id"] in seen:
            continue
        stratum, source = row["stratum"], row["source_id"]
        pool[stratum] += 1
        if per_stratum[stratum] >= UNITS_PER_STRATUM[stratum]:
            continue
        most = MOST_PER_SOURCE[stratum]
        if most is not None and per_source[stratum, source] >= most:
            passed_over[stratum] += 1
            continue
        per_stratum[stratum] += 1
        per_source[stratum, source] += 1
        unit = manifest[row["unit_id"]]
        taken.append({"draw_position": len(taken) + 1, "unit_id": row["unit_id"], "source_id": source,
                      "locator": unit["locator"], "stratum": stratum, "jurisdiction": unit["jurisdiction"],
                      "run_position": row["position"], "unit_sha256": unit["unit_sha256"],
                      "earlier_note": noted.get(row["unit_id"], ""), "manifest_sha256": row["manifest_sha256"]})
    short = {s: n - per_stratum[s] for s, n in UNITS_PER_STRATUM.items() if per_stratum[s] < n}
    if short:
        raise SystemExit(f"the pool does not give the numbers of the rule: missing {short}")
    return taken, {"pool": pool, "passed_over": passed_over, "sizing_units_in_held_out":
                   sum(1 for u in seen if manifest.get(u, {}).get("bucket") == "held-out")}


def text_of(rows: list[dict]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="fail if frozen/blind_subset.csv differs from what the rule gives")
    args = parser.parse_args()
    rows, facts = draw()
    text = text_of(rows)
    on_disk = SUBSET.read_text(encoding="utf-8") if SUBSET.is_file() else None
    if args.check:
        if on_disk != text:
            print(f"{SUBSET} is not what the rule gives from {MANIFEST}", file=sys.stderr)
            return 1
        print(f"{SUBSET.name}: {len(rows)} units, as the rule gives them")
        return 0
    if on_disk is not None and on_disk != text:
        print(f"{SUBSET} exists and differs; the draw is made once and is not replaced", file=sys.stderr)
        return 1
    SUBSET.write_text(text, encoding="utf-8")
    print(f"{SUBSET.name}: {len(rows)} units; manifest {manifest_hash()}")
    print(f"pool: {sum(facts['pool'].values())} held-out units ({facts['sizing_units_in_held_out']} sizing units left out)")
    for stratum, number in UNITS_PER_STRATUM.items():
        print(f"  {stratum}: {number} of {facts['pool'][stratum]}, {facts['passed_over'][stratum]} passed over for their source")
    for row in rows:
        print(f"  {row['draw_position']:>2}  {row['unit_id']}  {row['stratum']:<20} {row['source_id']}, {row['locator']}"
              + (f"  [{row['earlier_note']}]" if row["earlier_note"] else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
