#!/usr/bin/env python3
"""Check the stored drafts of a trial or run by program. Nothing in the stored files is changed.

    python benchmark/drafting/check_drafts.py run-01

For every unit the reply of its last attempt is read as the model wrote it, and every drafted line is checked:

  - the anchor stands word for word in the unit (runs of blanks and line breaks count as one blank);
  - every slot with a fixed list holds a value of that list (scope, modality, kind, second kind);
  - no slot the codebook requires is empty, and a statement outside the population carries only its sentence
    and its anchor.

What fails is listed in benchmark/drafts/<name>/checks/findings.csv, one line per finding, with a count per
kind of finding in summary.json beside it. Nothing is repaired: a finding is for the person who checks the
drafts. The program first compares every stored file with the hash in files.sha256 and stops if one differs.
"""

from __future__ import annotations

import argparse
import csv
import json
import sys
from collections import Counter
from pathlib import Path

from draft_statements import (DRAFTS, INSIDE_SLOTS, KINDS, MODALITIES, OUTSIDE_SLOTS, REPO, SCOPES, Sample, judge,
                              parse_reply, reply_text, sha256_bytes)

FIELDS = ("unit_id", "statement", "finding", "detail")


def one_blank(text: str) -> str:
    return " ".join(text.split())


def stored_files_unchanged(folder: Path) -> None:
    listing = folder / "files.sha256"
    if not listing.is_file():
        raise SystemExit(f"{listing} is missing: the run has not ended, or its list of files was not written")
    for line in listing.read_text(encoding="utf-8").splitlines():
        digest, _, name = line.partition("  ")
        path = folder / name
        if not path.is_file() or sha256_bytes(path.read_bytes()) != digest:
            raise SystemExit(f"{path} is not the file the list of the run records. Nothing is checked.")


def check_anchor(anchor: str, unit: str, table: bool) -> tuple[str, str] | None:
    """None if the anchor is fine, else the finding and its detail."""
    wanted, text = one_blank(anchor), one_blank(unit)
    if wanted in text:
        if table:
            rows = [one_blank(line) for line in unit.partition("\n---\n")[2].splitlines() if line.strip()]
            starts = sum(1 for row in rows if row.startswith(wanted) or wanted.startswith(row))
            if starts > 1:
                return "the anchor fits several rows", wanted[:80]
            if starts == 0:
                return "the anchor does not begin at the start of a row", wanted[:80]
        return None
    joined = text.replace("- ", "")
    if wanted.replace("- ", "") in joined:
        return "the anchor is found only after joining a word broken at a line end", wanted[:80]
    return "the anchor does not stand in the unit", wanted[:80]


def check_statement(statement, unit: str, table: bool) -> list[tuple[str, str]]:
    if not isinstance(statement, dict):
        return [("the line is not a record", str(statement)[:80])]
    found = []
    inside = statement.get("inside")
    if not isinstance(inside, bool):
        found.append(("'inside' is not true or false", repr(inside)))
    unknown = sorted(set(statement) - set(INSIDE_SLOTS))
    if unknown:
        found.append(("a slot the reply form does not have", ", ".join(unknown)))
    for slot in ("sentence", "anchor"):
        if not isinstance(statement.get(slot), str) or not statement[slot].strip():
            found.append(("a required slot is empty", slot))
    if isinstance(statement.get("anchor"), str) and statement["anchor"].strip():
        anchor = check_anchor(statement["anchor"], unit, table)
        if anchor:
            found.append(anchor)
    if inside is False:
        extra = sorted(slot for slot in statement if slot not in OUTSIDE_SLOTS and statement[slot] is not None)
        if extra:
            found.append(("a statement outside the population carries further slots", ", ".join(extra)))
        return found
    for slot in ("subject", "predicate", "object", "scope", "kind"):
        if not isinstance(statement.get(slot), str) or not statement[slot].strip():
            found.append(("a required slot is empty", slot))
    for slot, values in (("scope", SCOPES), ("modality", MODALITIES), ("kind", KINDS + ("other",)),
                         ("second_kind", KINDS)):
        value = statement.get(slot)
        if value is not None and value != "" and value not in values:
            found.append(("a value that is not on its list", f"{slot}: {value!r}"))
    for slot in ("modality", "condition", "valid_from", "valid_until", "priority", "second_kind", "note"):
        value = statement.get(slot)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            found.append(("an empty slot is not null", f"{slot}: {value!r}"))
    if statement.get("kind") == "other" and not statement.get("note"):
        found.append(("the kind is 'other' and no note says what the statement is", ""))
    if statement.get("second_kind") is not None and statement.get("second_kind") == statement.get("kind"):
        found.append(("the second kind repeats the kind", str(statement.get("kind"))))
    return found


def check_folder(folder: Path, sample: Sample | None = None) -> tuple[list[dict], dict]:
    stored_files_unchanged(folder)
    sample = sample or Sample()
    settings = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    last = {}
    for path in sorted((folder / "units").glob("*.json")):
        record = json.loads(path.read_text(encoding="utf-8"))
        if record["unit_id"] not in last or record["attempt"] > last[record["unit_id"]]["attempt"]:
            last[record["unit_id"]] = record
    findings, counts, kinds = [], Counter(), Counter()
    lines = inside = 0
    for unit_id, record in sorted(last.items()):
        row = sample.by_id[unit_id]
        if row["bucket"] != ("unselected" if settings["kind"] == "trial" else "held-out"):
            raise SystemExit(f"{unit_id} is in the bucket {row['bucket']}; it does not belong into a {settings['kind']}")
        unit = sample.text(row)                           # refuses a unit of the blind subset
        verdict = judge(record)
        if verdict != "ok":
            findings.append({"unit_id": unit_id, "statement": "", "finding": "no usable reply after the last attempt",
                             "detail": verdict})
            continue
        reply, fenced = parse_reply(reply_text(record["result"]["message"]))
        if fenced:
            findings.append({"unit_id": unit_id, "statement": "", "finding": "the reply came in a code fence",
                             "detail": ""})
        unknown = sorted(set(reply) - {"statements", "unit_note"})
        if unknown:
            findings.append({"unit_id": unit_id, "statement": "", "finding": "a field the reply form does not have",
                             "detail": ", ".join(unknown)})
        if not reply["statements"] and not reply.get("unit_note"):
            findings.append({"unit_id": unit_id, "statement": "",
                             "finding": "no statement and no note that says why", "detail": ""})
        table = row["stratum"] in ("tabular-categorical", "numeric tabular")
        for number, statement in enumerate(reply["statements"], 1):
            lines += 1
            if isinstance(statement, dict) and statement.get("inside") is True:
                inside += 1
                kinds[str(statement.get("kind"))] += 1
            for finding, detail in check_statement(statement, unit, table):
                findings.append({"unit_id": unit_id, "statement": number, "finding": finding, "detail": detail})
    for finding in findings:
        counts[finding["finding"]] += 1
    summary = {"folder": folder.name, "units_with_a_stored_reply": len(last), "drafted_lines": lines,
               "inside": inside, "outside": lines - inside, "kinds_of_the_inside_lines": dict(sorted(kinds.items())),
               "findings": dict(sorted(counts.items())),
               "lines_with_a_finding": len({(f["unit_id"], f["statement"]) for f in findings if f["statement"] != ""})}
    stored_files_unchanged(folder)
    return findings, summary


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("name", help="name of the folder under benchmark/drafts/")
    args = parser.parse_args(argv)
    folder = DRAFTS / args.name
    findings, summary = check_folder(folder)
    out = folder / "checks"
    out.mkdir(exist_ok=True)
    with (out / "findings.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(findings)
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print("written:", (out / "findings.csv").relative_to(REPO), "and summary.json", file=sys.stderr)


if __name__ == "__main__":
    main()
