#!/usr/bin/env python3
"""Draw the held-out sample from the candidate units and write the full manifest (EX-05, amended 7 December 2026).

Usage (from the repository root, after cut_units.py):
    .venv/bin/python experiments/sample/draw_heldout.py                  # draw, write out/manifest_full_draft.csv, print the report
    .venv/bin/python experiments/sample/draw_heldout.py --check          # draw again and compare with out/manifest_full_draft.csv
    .venv/bin/python experiments/sample/draw_heldout.py --check-frozen   # draw again and compare with frozen/manifest.csv
    .venv/bin/python experiments/sample/draw_heldout.py --write-frozen   # write frozen/manifest.csv; refuses to change an existing freeze

Reads   out/manifest_draft.csv and out/units/ (from cut_units.py), sample_rules.yaml (section held_out) and the two
        design files it names (the dated units, the author's screen of the federal law).
Writes  out/manifest_full_draft.csv: one row per unit with its final bucket (development, pilot, canary, twin,
        held-out, unselected), its design stratum and its inclusion probability.

The design is a stratified draw with unequal probabilities. Most design strata are taken whole (probability 1);
the catalogue and the Munich site lists are drawn by seed. Estimates pooled over design strata weight a unit by
the inverse of its inclusion probability. A candidate that belongs to no design stratum has probability 0 and is
"unselected": the sample makes no claim about such units (for Munich: sections that are neither dated nor on a
shared matter nor a number table).
Everything is deterministic: same cut, same rules and same design files give a byte-identical manifest.
"""
import csv, hashlib, io, json, random, re, sys
from collections import Counter
from pathlib import Path
import yaml

HERE = Path(__file__).resolve().parent
OUT = HERE / "out"
RULES = yaml.safe_load((HERE / "sample_rules.yaml").read_text(encoding="utf-8"))
H = RULES["held_out"]
SEED = RULES["seed"]
FROZEN_DP = HERE / "frozen" / "development-pilot.csv"
FROZEN = HERE / "frozen" / "manifest.csv"
FIELDS_OUT = ["unit_id", "unit_file", "unit_sha256", "unit_bytes", "source_id", "source_path", "source_sha256", "locator",
              "stratum", "jurisdiction", "authority_class", "bucket", "design_stratum", "inclusion_probability",
              "chunk_rule", "selection_seed", "retrieval_date", "rules_version"]
FROZEN_KEYS = ["unit_id", "unit_sha256", "unit_bytes", "source_id", "source_sha256", "locator", "stratum", "jurisdiction",
               "authority_class", "bucket", "design_stratum", "inclusion_probability"]


def unit_text(u):
    return (OUT / "units" / f"{u}.txt").read_text(encoding="utf-8")


def part_title(u):
    for line in unit_text(u).splitlines():
        if line.startswith("Teil:"):
            return line[5:].strip()
        if line == "---":
            break
    return ""


def draw():
    rows = list(csv.DictReader((OUT / "manifest_draft.csv").open(encoding="utf-8")))
    by_id = {r["unit_id"]: r for r in rows}
    twins = set(H["twins"])
    not_candidates = [u for u in twins if by_id.get(u, {}).get("bucket") != "candidate"]
    assert not not_candidates, f"twin units that are not candidates: {not_candidates}"
    pool = [r for r in rows if r["bucket"] == "candidate" and r["unit_id"] not in twins
            and r["source_id"] not in set(H["not_drawn_sources"])]
    in_pool = {r["unit_id"] for r in pool}
    design = {}                                     # unit_id -> (design stratum, inclusion probability)

    def take(units, name, prob=1.0):
        for u in units:
            if u in in_pool and u not in design:
                design[u] = (name, prob)

    T = H["take_all"]
    # 1. dated units (federal ones enter through the screen)
    dated = list(csv.DictReader((HERE / T["dated_file"]).open(encoding="utf-8")))
    unknown = [r["unit_id"] for r in dated if r["unit_id"] not in by_id]
    assert not unknown, f"dated units not in the cut: {unknown}"
    take(sorted(r["unit_id"] for r in dated if by_id[r["unit_id"]]["jurisdiction"] != "federal"), "dated")
    # 2. sections of the city statutes on a shared matter
    S = T["shared_matter"]
    src_re = re.compile(S["sources"])
    matter = {}
    for r in pool:
        if not src_re.match(r["source_id"]) or r["locator"] in ("preamble", "annex"):
            continue
        title = part_title(r["unit_id"])
        if any(x in title for x in S.get("not_titles", [])):
            continue
        hit = next((m for m, pat in S["matters"].items() if re.search(pat, title, re.I)), None)
        over = S.get("by_source", {}).get(r["source_id"])
        if hit is None and over and r["locator"].startswith(over["locator_prefix"]):
            hit = over["matter"]
        if hit:
            matter[r["unit_id"]] = hit
    take(sorted(matter), "shared matter")
    # 3. federal law as screened by the author
    screen = list(csv.DictReader((HERE / T["federal_screen_file"]).open(encoding="utf-8")))
    federal = {r["unit_id"] for r in pool if r["jurisdiction"] == "federal"}
    screened = {r["unit_id"] for r in screen}
    assert federal <= screened, f"federal candidates without a screening decision: {sorted(federal - screened)[:5]}"
    take(sorted(r["unit_id"] for r in screen if r["decision"] == "in" and r["stratum"] == "free text"), "federal law, screened")
    take(sorted(r["unit_id"] for r in screen if r["decision"] == "in" and r["stratum"] != "free text"), "federal code list, screened")
    # 4. every remaining candidate of the jurisdictions taken whole (the catalogue has no jurisdiction)
    for j in T["jurisdictions"]:
        take(sorted(r["unit_id"] for r in pool if r["jurisdiction"] == j), f"{j}, all")
    # 5. number tables that are not site lists
    R = H["random"]
    site_re = re.compile(R["site_lists"]["sources"])
    if T.get("fee_tables"):
        take(sorted(r["unit_id"] for r in pool if r["stratum"] == "numeric tabular" and not site_re.match(r["source_id"])),
             "fee tables")
    # 6. random: catalogue products whose packaging names a material
    mat = re.compile(R["catalogue"]["material"], re.I)

    def names_material(u):
        e = json.loads(unit_text(u).split("\n---\n", 1)[1])
        return bool(mat.search(str(e.get("packaging", ""))) or any(mat.search(x) for x in e.get("packaging_tags", [])))

    frame = sorted(r["unit_id"] for r in pool if r["stratum"] == "catalogue" and names_material(r["unit_id"]))
    n = R["catalogue"]["n"]
    take(random.Random(f"{SEED}:held-out:catalogue").sample(frame, n), "catalogue, packaging names a material", n / len(frame))
    # 7. random: Munich site lists, as many as the numeric floor needs
    relabel = H.get("relabel_after_draw", {})

    def final_stratum(u):
        return relabel.get(u, by_id[u]["stratum"])

    sites = sorted(r["unit_id"] for r in pool if site_re.match(r["source_id"]))
    need = max(0, H["floor_per_stratum"] - sum(1 for u in design if final_stratum(u) == "numeric tabular"))
    take(random.Random(f"{SEED}:held-out:site-lists").sample(sites, need), "site lists", need / len(sites))

    out = []
    for r in rows:
        u, row = r["unit_id"], dict(r)
        if u in twins:
            row.update(bucket="twin", design_stratum="twin", inclusion_probability="")
        elif u in design:
            row.update(bucket="held-out", design_stratum=design[u][0], inclusion_probability=f"{design[u][1]:.6f}",
                       stratum=final_stratum(u))
        elif r["bucket"] == "candidate":
            row.update(bucket="unselected", design_stratum="", inclusion_probability="0.000000")
        else:                                       # development, pilot, canary: fixed before the draw
            row.update(design_stratum=r["bucket"], inclusion_probability="")
        row["rules_version"] = RULES["version"]
        out.append(row)
    return out, matter


def manifest_bytes(rows, fields=FIELDS_OUT):
    buf = io.StringIO()
    w = csv.DictWriter(buf, fieldnames=fields, lineterminator="\n", extrasaction="ignore")
    w.writeheader()
    for r in sorted(rows, key=lambda r: r["unit_id"]):
        w.writerow(r)
    return buf.getvalue().encode("utf-8")


def checks(rows):
    """The rules the draw has to meet; returns a list of problems."""
    problems = []
    held = [r for r in rows if r["bucket"] == "held-out"]
    per = Counter(r["stratum"] for r in held)
    for s in ("numeric tabular", "tabular-categorical", "catalogue", "free text"):
        if per[s] < H["floor_per_stratum"]:
            problems.append(f"stratum {s}: {per[s]} held-out units, floor {H['floor_per_stratum']}")
    bound = [r for r in rows if r["bucket"] in ("development", "pilot", "held-out") and r["jurisdiction"] in
             ("Frankfurt", "campus", "Munich", "Berlin")]
    c = Counter(r["jurisdiction"] for r in bound)
    fc = (c["Frankfurt"] + c["campus"]) / len(bound)
    if fc < RULES["shares"]["frankfurt_and_campus_min"]:
        problems.append(f"Frankfurt and campus share {fc:.3f} below {RULES['shares']['frankfurt_and_campus_min']}")
    frozen = {r["unit_id"]: r for r in csv.DictReader(FROZEN_DP.open(encoding="utf-8"))}
    now = {r["unit_id"]: r for r in rows}
    for u, f in frozen.items():
        if now[u]["bucket"] != f["bucket"] or now[u]["unit_sha256"] != f["unit_sha256"] or now[u]["stratum"] != f["stratum"]:
            problems.append(f"{u}: differs from the freeze of the development and pilot units")
    extra = [r["unit_id"] for r in rows if r["bucket"] in ("development", "pilot") and r["unit_id"] not in frozen]
    if extra:
        problems.append(f"development or pilot units not in the freeze: {extra}")
    return problems


def report(rows, matter):
    held = [r for r in rows if r["bucket"] == "held-out"]
    print(f"{len(rows)} units: " + ", ".join(f"{b} {n}" for b, n in sorted(Counter(r['bucket'] for r in rows).items())))
    print("\nHeld-out units by design stratum:")
    for (name, p), n in sorted(Counter((r["design_stratum"], r["inclusion_probability"]) for r in held).items(),
                               key=lambda x: -x[1]):
        print(f"  {name:40} {n:4}   inclusion probability {float(p):.3f}")
    print(f"  {'total':40} {len(held):4}")
    print("\nBy modality stratum:", ", ".join(f"{s} {n}" for s, n in sorted(Counter(r['stratum'] for r in held).items())))
    print("By jurisdiction:   ", ", ".join(f"{j} {n}" for j, n in sorted(Counter(r['jurisdiction'] for r in held).items())))
    bound = [r for r in rows if r["bucket"] in ("development", "pilot", "held-out") and r["jurisdiction"] in
             ("Frankfurt", "campus", "Munich", "Berlin")]
    c = Counter(r["jurisdiction"] for r in bound)
    print(f"Shares over development, pilot and held-out ({len(bound)} units tied to a city or the campus): "
          f"Frankfurt and campus {(c['Frankfurt'] + c['campus']) / len(bound):.1%}, Munich {c['Munich'] / len(bound):.1%}, "
          f"Berlin {c['Berlin'] / len(bound):.1%}")
    per_matter = Counter()
    cities = {}
    for r in held:
        m = matter.get(r["unit_id"])
        if m:
            per_matter[m] += 1
            cities.setdefault(m, set()).add(r["jurisdiction"])
    print("Shared matters (held-out sections, cities): " + "; ".join(
        f"{m} {n} ({', '.join(sorted(cities[m]))})" for m, n in sorted(per_matter.items())))
    cell = len(held) + sum(1 for r in rows if r["bucket"] in ("development", "twin", "canary"))
    print(f"Units a cell processes (held-out, development, twin, canary): {cell}")


def main():
    rows, matter = draw()
    mb = manifest_bytes(rows)
    problems = checks(rows)
    if "--check-frozen" in sys.argv or "--write-frozen" in sys.argv:
        fb = manifest_bytes(rows, FROZEN_KEYS)
        if "--write-frozen" in sys.argv:
            if problems:
                sys.exit("not frozen, the draw has problems:\n  " + "\n  ".join(problems))
            if FROZEN.exists() and FROZEN.read_bytes() != fb:
                sys.exit(f"{FROZEN} exists and differs from the current draw. A freeze is not rewritten; "
                         "a change is a logged deviation with a new file.")
            FROZEN.write_bytes(fb)
            print(f"wrote {FROZEN.relative_to(HERE.parents[1])}: {len(rows)} units, sha256 {hashlib.sha256(fb).hexdigest()}")
            return
        same = FROZEN.exists() and FROZEN.read_bytes() == fb
        print(f"frozen manifest {'identical' if same else 'DIFFERS or missing'}; sha256 of the current draw "
              f"{hashlib.sha256(fb).hexdigest()}")
        sys.exit(0 if same else 1)
    if "--check" in sys.argv:
        same = (OUT / "manifest_full_draft.csv").read_bytes() == mb
        print(f"manifest identical: {same} | problems: {len(problems)}")
        for p in problems:
            print("  ", p)
        sys.exit(0 if same and not problems else 1)
    (OUT / "manifest_full_draft.csv").write_bytes(mb)
    report(rows, matter)
    print(f"\nproblems: {len(problems)}")
    for p in problems:
        print("  ", p)
    print(f"wrote out/manifest_full_draft.csv, sha256 {hashlib.sha256(mb).hexdigest()}")


if __name__ == "__main__":
    main()
