#!/usr/bin/env python3
"""The order in which every cell of the main run goes through its units.

One order for all cells (decision on run order and isolation of 4 November 2026: "a seeded unit order
identical across all cells"). The units of a cell are the held-out, development, canary and twin units of
the frozen manifest: 476. They are ordered by the SHA-256 of "<SHA-256 of the manifest>:<unit id>",
ascending. The seed is therefore the frozen sample itself: nobody picks a number, and the order can be
computed again from the manifest in any language.

    python experiments/sample/run_order.py            # write frozen/run_order.csv
    python experiments/sample/run_order.py --check    # fail if the file on disk differs

The file names the manifest it was made from in its first column header line, so a run order made from
another manifest cannot be mistaken for this one.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
MANIFEST = HERE / "frozen" / "manifest.csv"
RUN_ORDER = HERE / "frozen" / "run_order.csv"
BUCKETS = ("held-out", "development", "canary", "twin")     # what a cell of the main run is given
FIELDS = ("position", "unit_id", "source_id", "stratum", "bucket", "order_key", "manifest_sha256")


def manifest_hash(path: Path = MANIFEST) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def order_key(manifest_sha256: str, unit_id: str) -> str:
    return hashlib.sha256(f"{manifest_sha256}:{unit_id}".encode("utf-8")).hexdigest()


def run_order(path: Path = MANIFEST) -> list[dict]:
    seed = manifest_hash(path)
    with path.open(encoding="utf-8", newline="") as handle:
        units = [row for row in csv.DictReader(handle) if row["bucket"] in BUCKETS]
    ids = [row["unit_id"] for row in units]
    if len(set(ids)) != len(ids):
        raise SystemExit("a unit id occurs twice in the manifest")
    units.sort(key=lambda row: order_key(seed, row["unit_id"]))
    return [{"position": position, "unit_id": row["unit_id"], "source_id": row["source_id"], "stratum": row["stratum"],
             "bucket": row["bucket"], "order_key": order_key(seed, row["unit_id"]), "manifest_sha256": seed}
            for position, row in enumerate(units, 1)]


def text_of(rows: list[dict]) -> str:
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--check", action="store_true", help="fail if frozen/run_order.csv differs from what the manifest gives")
    args = parser.parse_args()
    rows = run_order()
    text = text_of(rows)
    if args.check:
        if not RUN_ORDER.is_file() or RUN_ORDER.read_text(encoding="utf-8") != text:
            print(f"{RUN_ORDER} is not the run order of {MANIFEST}", file=sys.stderr)
            return 1
        print(f"{RUN_ORDER.name}: {len(rows)} units, as the manifest gives them")
        return 0
    RUN_ORDER.write_text(text, encoding="utf-8")
    counts = {bucket: sum(1 for row in rows if row["bucket"] == bucket) for bucket in BUCKETS}
    print(f"{RUN_ORDER.name}: {len(rows)} units ({', '.join(f'{n} {b}' for b, n in counts.items())}); manifest {rows[0]['manifest_sha256']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
