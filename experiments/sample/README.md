# Source sample

Cuts the sources on disk into self-contained source units, draws the held-out sample and writes the manifest.
**Frozen since 8 December 2026: the full manifest** (`frozen/manifest.csv`, 1,037 units, rules version 1.0; section
"Frozen: the full manifest" below). The 32 development and 12 pilot units were frozen first, on 15 November 2026.
Every choice in `sample_rules.yaml` is decided; a later change is a logged deviation with a new file.

| File | What it is |
|---|---|
| `sample_rules.yaml` | Every choice: which source is in, its modality stratum, jurisdiction and authority class, what the agent sees as its identity, the chunk size per modality, the seed, the bucket sizes. Each excluded file is listed with its reason. |
| `cut_units.py` | Deterministic cutter and selector. `--check` re-cuts and compares with `out/`. |
| `draw_heldout.py` | Deterministic draw of the held-out sample from the cut (section `held_out` of the rules). `--check` draws again and compares; `--check-frozen` compares with the freeze. |
| `design/dated_units.csv`, `design/federal_screen.csv` | The two lists the draw reads: units with a validity date of a rule, and the author's screen of the federal law by section. Tracked. |
| `out/units/<unit_id>.txt` | One file per unit: exactly what an agent is handed (identity lines, `---`, content). Not tracked. |
| `out/manifest_draft.csv` | One row per unit: hashes, source, locator, stratum, jurisdiction, authority class, bucket, chunk rule, seed. Not tracked. |
| `frozen/development-pilot.csv` | The manifest rows of the frozen development and pilot units. Tracked. |
| `frozen/manifest.csv` | The frozen full manifest: every unit with its bucket, design stratum and inclusion probability. Tracked. |
| `out/manifest_full_draft.csv` | The draw's full output, with the unit files and chunk rules. Not tracked. |
| `run_order.py`, `frozen/run_order.csv` | The order in which every cell goes through its units (section below). |
| `draw_blind_subset.py`, `frozen/blind_subset.csv` | The 24 held-out units that are coded by hand before any draft of their statements exists (section below). |
| `design/sizing_units.csv` | The 23 units whose statements were drafted for the sizing of the sample; the author has read those drafts, so they are left out of the blind subset. |

```bash
.venv/bin/python experiments/sample/cut_units.py           # cut and select
.venv/bin/python experiments/sample/cut_units.py --check   # reproducibility check
.venv/bin/python experiments/sample/cut_units.py --check-frozen   # the current cut still gives the frozen units
.venv/bin/python experiments/sample/draw_heldout.py                # draw the held-out sample from the cut
.venv/bin/python experiments/sample/draw_heldout.py --check-frozen # the current cut and draw still give the frozen manifest
```

## Frozen: development and pilot units (15 November 2026)

First step of the sample freeze (F2); the agreement names 14 November for it, it was done one day later. The full manifest followed on 8 December (section above).

- **44 units:** 32 development (eight per modality stratum) and 12 pilot (three per stratum).
- **File:** `frozen/development-pilot.csv`, SHA-256 `f9bda60a8bc4208abd36d1c56d610e808813c9a1151e75f88eff39176a8aca49`. Cut under rules version `draft-0.4`.
- **What the freeze fixes** for each of these units: its id, the hash and size of its text, its source file and that file's hash, its locator, stratum, jurisdiction, authority class and bucket. `--check-frozen` re-cuts the sources and fails if any of that differs, or if another unit has become a development or pilot unit.
- **What it did not fix:** the candidates. They were fixed with the full manifest on 8 December 2026.
- The unit texts are not in the repository (several sources have no recorded licence). Whoever has the source files reproduces them byte for byte with the cutter; the PDF extractor's version is part of each row's chunk rule.
- `--write-frozen` refuses to change an existing freeze. A change is a logged deviation with a new file.
- Ten of the 44 units are older FES material (the A-to-Z list, the bin leaflets, the sorting flyer, the facility list) whose permission for reuse is not recorded in `sources/manifest.csv`; consent is requested.

## Frozen: the full manifest (8 December 2026)

Second and last step of the sample freeze (F2).

- **File:** `frozen/manifest.csv`, SHA-256 `17c4702059df4e459b59e086c5f27433a3fe820fd022a497a946417cc5df9a9e`. 1,037 units,
  rules version 1.0: 408 held-out, 32 development, 12 pilot, 21 canary, 15 twin, 549 unselected.
- **What the freeze fixes** for every unit: its id, the hash and size of its text, its source file and that file's hash, its
  locator, stratum, jurisdiction, authority class, bucket, design stratum and inclusion probability. The rows of the
  development and pilot units agree with the first freeze (`frozen/development-pilot.csv`, unchanged).
- `draw_heldout.py --check-frozen` cuts nothing itself: run `cut_units.py` first, then it draws again and fails if the result
  differs from the frozen file. `--write-frozen` refuses to change the freeze.
- The unit texts are not in the repository (several sources have no recorded licence). Whoever has the source files
  reproduces them byte for byte with the cutter.

`draw_heldout.py` draws the held-out sample from the candidates of the cut and writes `out/manifest_full_draft.csv`: every
unit with its final bucket, its design stratum and its inclusion probability. The rules are the section `held_out` of
`sample_rules.yaml`; the two lists it names are in `design/`.

```bash
.venv/bin/python experiments/sample/cut_units.py              # first: the cut
.venv/bin/python experiments/sample/draw_heldout.py           # the draw and its report
.venv/bin/python experiments/sample/draw_heldout.py --check   # reproducibility and the rules (floors, shares, freeze)
```

The design is a stratified draw with unequal probabilities (EX-05, amended 7 December 2026). Design strata taken whole
have inclusion probability 1; two strata are drawn by seed. Pooled estimates weight a unit by the inverse of its probability.

| Design stratum | Units | Inclusion probability |
|---|---|---|
| Frankfurt, every remaining candidate | 106 | 1 |
| Campus, every remaining candidate (the group 3 list is not drawn) | 74 | 1 |
| Federal law, sections the author screened in (`design/federal_screen.csv`) | 59 | 1 |
| Shared matter: sections of the city statutes on one of ten matters all three cities rule | 43 | 1 |
| Dated: units with a validity date of a rule (`design/dated_units.csv`) | 38 | 1 |
| Berlin, every remaining candidate | 31 | 1 |
| Catalogue: products whose packaging names a material | 25 of 154 | 0.162 |
| Federal code list, units the author screened in | 19 | 1 |
| Fee tables (number tables that are not site lists) | 9 | 1 |
| Munich site lists, as many as the floor of 20 number tables needs | 4 of 46 | 0.087 |
| **Held-out** | **408** | |

- **A cell processes 476 units:** 408 held-out, 32 development, 15 twin, 21 canary.
- **Shares** over development, pilot and held-out (334 units tied to a city or the campus): Frankfurt and campus 70.4 %,
  Munich 14.4 %, Berlin 15.3 %.
- **By modality stratum:** free text 232, tabular-categorical 131, catalogue 25, numeric tabular 20 (four Berlin fee sections
  are relabelled numeric tabular after the draw, `relabel_after_draw`).
- **Unselected, with probability 0:** 549 candidates. The sample makes no claim about them: federal sections and code-list
  units screened out (272), catalogue entries not drawn or without a material word (164), Munich sections that are neither
  dated nor on a shared matter nor a fee table and the site lists not drawn (84), the group 3 list (29).
- **Twin:** the 15 public units that answer the twins of the canary questions; out of the pool before the draw.
- **Confirmed by the author before the freeze (8 December):** the 15 twin units are fixed before the canary questions are
  released; the campus workbook, the facility map and the Frankfurt strategy report stay in whole; the values the freeze of
  15 November already depended on (seed, chunk sizes, the catalogue's 200 entries, the identity lines) are decided as they are.

## The order of the units in a cell (10 December 2026)

Every cell of the main run goes through the same 476 units in the same order: the held-out, development, canary and twin units of the frozen manifest. The decision on run order and isolation of 4 November asks for "a seeded unit order identical across all cells".

- **The rule:** the units are ordered by the SHA-256 of `<SHA-256 of the manifest>:<unit id>`, ascending. The seed is the frozen sample itself, so nobody picks a number, and the order can be computed again from the manifest in any language.
- **The file:** [`frozen/run_order.csv`](frozen/run_order.csv), written by [`run_order.py`](run_order.py). Columns: position, unit id, source, stratum, bucket, the order key, and the hash of the manifest it was made from.
- **Check:** `python experiments/sample/run_order.py --check` fails if the file is not the order of the manifest on disk.
- The pilot units and the units not selected are in no cell.

## The units coded by hand first (13 December 2026)

The comparison of a drafted answer key with a hand-coded one (decision on a language model as judge, amended 10 December 2026) counts only on units the author codes first, without having seen a draft of them. 24 held-out units are set apart for it. Their statements are drafted only after the hand coding is done.

- **Pool:** the 408 held-out units without the 13 of them whose statements were drafted for the sizing of the sample (`design/sizing_units.csv`): 395.
- **A fixed number per modality stratum:** free text 12, tabular-categorical 4, numeric tabular 4, catalogue 4. Every stratum has a floor of four. The eight further units go to free text, the largest stratum and the one whose statements vary most. The comparison counts statements, and a unit of a table stratum holds about three times as many as a free-text unit.
- **Order:** within a stratum the units are taken in the order of `frozen/run_order.csv`. Nobody picks a number.
- **Spread over the sources:** a source gives at most two units in free text and at most one in the two table strata; a unit whose source has reached that number is passed over (18 tabular-categorical and 7 numeric tabular units were; none in free text). The catalogue stratum has one source.
- **The file:** [`frozen/blind_subset.csv`](frozen/blind_subset.csv), SHA-256 `8c29faabfd4d5867f97f2a6781dccdb1008a93323f53860d140328d7cfb8d004`, written by [`draw_blind_subset.py`](draw_blind_subset.py). The draw is made once: the script refuses to replace a file that differs from what the rule gives. `--check` draws again and compares.
- **What came out:** free text from nine sources (Berlin 3 units, Munich 4, Frankfurt 3, federal law 2); tabular-categorical from the campus workbook, the FES A-to-Z list, the federal code list and the facility map; numeric tabular from two Munich fee statutes, the Berlin fee statute and the Munich site lists; four catalogue products.
- **Column `earlier_note`:** three units (two federal sections, one unit of the federal code list) have a one-line note in `design/federal_screen.csv` on why they are in the sample. That note is no draft of statements; the column records that it exists.
- The subset is not a miniature of the sample. Results on it are reported per stratum, not pooled.

## Draft 0.6 (7 December 2026)

(Record of the last change to the cut before the freeze.) Two fixes to the cut, both on candidate units only; `--check-frozen` passes (0 problems).

- An inline section heading may carry a dot after its number. Munich 271 „§ 1a. Abfallvermeidung“ was merged into § 1 and is now a unit of its own (`uc153e59c0470`); the text of § 1 (`u5b7126c880fa`) is shorter.
- `annex_heading`: an annex after the last section is a unit of its own. The Berlin fee statute's administrative fee list („Anlage: Verwaltungsgebührenverzeichnis“) is cut off § 19, which keeps only the entry into force (`u131834a86683`); the annex is `ub3b5f3ac9991`.
- Not done here, on purpose: relabelling Berlin fee sections with amounts (§§ 4, 6, 9 and the annex) as number tables. Done before the held-out draw, it changes the seeded shuffle of the numeric pilot and a frozen pilot unit drops out (tested on 7 Dec); it is applied after the draw (`held_out.relabel_after_draw`).

1,037 units.

## Canary units (28 November 2026)

The canary bucket of the contamination decision (EX-16): invented rules of a fictitious municipality, Gemeinde Ormsbach, that contradict what a model may remember. An agent that reads the unit stores the rule as written; an agent that answers from memory gets it wrong.

- **21 units from five synthetic sources** in `sources/raw/ormsbach/`: excerpts of a waste statute (8 units), a fee statute (8) and a bulky-waste fee statute (2), an A-to-Z list (2) and an information page on the residual bin (1). Rules version `draft-0.5`.
- **Same readers, same look.** The statutes are PDFs and the page is a DOCX, made with LibreOffice from flat ODF, so the cutter reads them with the readers of the real sources and the units look like theirs.
- **Bucket `canary` from the start** (`canary: true` in `sample_rules.yaml`). These units never enter development, pilot or held-out, take no part in the draw, and count in no headline figure. `--check-frozen` passes unchanged.
- **Excerpts:** the statutes hold only the sections written for the bucket, so their section numbers skip. `max_section_gap` lets the cutter accept a heading up to nine numbers on; the default for every other statute stays three.
- Which rules are invented is recorded outside the repository, so that no agent-visible path holds it.

## State on 15 November 2026

- 1,014 units from 30 source files; all four modality strata are present. Rules version `draft-0.4` (980 units under `draft-0.2` of 13 November, before the fee sections were cut; `draft-0.3` had the cut without the page clean-up).

| Stratum | Frankfurt | Campus | Federal | Munich | Berlin | Products |
|---|---|---|---|---|---|---|
| numeric tabular | 8 | 0 | 0 | 59 | 2 | 0 |
| tabular-categorical | 49 | 107 | 49 | 0 | 0 | 0 |
| catalogue | 0 | 0 | 0 | 0 | 0 | 200 |
| free text | 110 | 0 | 305 | 74 | 51 | 0 |

Decided on 13 November 2026 and applied in `sample_rules.yaml`:

- **Statutes and federal acts are in the sample.**
- **The two city statistics tables are out:** city totals, not rules for a household.
- **Eight development and three pilot units per stratum.** The three numeric pilot units come from the Munich and Berlin fee statutes (`pilot_allowed`); those sources never enter development.
- **Shares** (Frankfurt and campus at least 70 %, each contrast city about 15 %) apply to the units tied to a city or the campus. Federal and product units are reported as their own groups. The cutter prints the shares; today they are 60 %, 29 % and 12 % over all 460 such units, before any draw of the held-out sample. The cut of the fee sections added more Munich than Frankfurt units; the draw of the held-out sample has to bring the shares to the target.
- **Campus:** planned without the intranet rules; the campus sources are the two student compilations.
- **Operators' content** (guides, site list, collection calendar of FES, AWM and BSR) needs consent. Consent is requested; the sample is planned without it.

What follows from that:

- **A fee statute is free text except its fee sections.** The sections that hold the fee tables are labelled numeric tabular (`stratum_overrides`), for Frankfurt, Munich and Berlin alike. Before, the Munich and Berlin fee statutes were numeric as a whole, which put 37 text sections into the numeric stratum.
- **Fee sections are cut at their numbered paragraphs** (decided 15 November 2026; `split_paragraphs`). Each numbered paragraph, (1), (2), ..., is one unit, with the section's heading lines repeated in front and the paragraph number in the `Teil` line. A piece is numeric tabular if at least two of its lines hold an amount (`chunk.table_min_amount_lines`); a piece with one amount or none is a sentence and stays free text, like the rest of the statute. A section without at least two numbered paragraphs stays whole; that is the case for both Berlin fee sections, which are divided by letters, not by numbered paragraphs.
- **The numeric stratum now holds 23 fee tables** (seven before the cut): Frankfurt 8, Munich 13, Berlin 2. All eight Frankfurt tables are the development units of the stratum. The three pilot units are one Berlin section and two Munich paragraphs. **Twelve fee tables remain for the held-out sample** (Munich 11, Berlin 1; two before the cut), beside 46 units of Munich site lists. Eighteen paragraph pieces are sentences and went to free text (Munich 14, Frankfurt 4).
- The numeric pilot units come from the sources marked `pilot_allowed` only (`buckets.pilot_only_from_pilot_allowed`); before, that followed from Frankfurt having too few numeric units and was not stated as a rule.
- The cut changed which Frankfurt fee-statute text section is in development (section 7 in place of section 10), because the seeded shuffle runs per source and stratum. No unit that kept its id changed its content.
- Munich and Berlin have no A-to-Z guide in the sample.
- 25 snapshots were added on 12 November (statutes of the three cities, five federal acts as XML, open-data tables) with rows in `sources/manifest.csv`; the pending Frankfurt amendments for 1 January 2027 are on disk but not cut.
- Sources marked `held_out_only` (Munich, Berlin, federal acts other than the waste list) never enter development; they enter the pilot only where `pilot_allowed` says so. Every unit outside development and pilot is `candidate`.
- Not in the sample yet: Open Food Facts (needs the subsample rule), EU Ecolabel (needs a snapshot), the Hessian act (save by hand, the portal needs a browser). The canary units were added on 28 November 2026 (section below).
- Unit ids are neutral (`u` plus twelve hex digits of a hash of source and locator), so a unit's name tells an agent nothing about its bucket.
- `out/` is ignored by Git: several sources have no recorded licence.

## Known limits of this draft

- PDF text comes from `pdftotext -layout`; the version is written into each row's chunk rule. Line breaks and hyphenation are those of the PDF.
- Statutes are cut at section headings: a number alone on a line (Frankfurt) or "§ n Title" on one line (Munich, Berlin). The body starts at the last heading numbered 1 and a heading is accepted only if its number follows the previous one; check the section list of every new statute.
- The manifest has one `bucket` field (development, pilot, candidate, canary; later held-out). The register also reports results by whether the schema designers had seen the material (BE-05); that is a second label per source and is not in the manifest yet.
- A fee statute is one source with one stratum; single sections are moved to another stratum with `stratum_overrides`, and the sections under `split_paragraphs` are cut at their numbered paragraphs. A paragraph that points to another one ("the fees of paragraph 2") cannot be read completely from its own piece. Pieces of one section are not independent of each other; an analysis by unit has to treat them as one cluster. The largest fee unit is now a whole Berlin section (7,749 bytes).
- Running page headers and footers are dropped from the Munich and Berlin statutes (decided 15 November 2026; `page_furniture`), as they already were from the Frankfurt statutes (`drop_lines`). Munich: the statute's name and number with its "Stand" date at the top of a page, the page number at the bottom. Berlin: the gazette's "Veröffentlichungen" at the top and its issue line at the bottom. They are dropped by their position on the page, the first or last non-empty lines, never by pattern alone, and a page number only if it equals the number of the page. The federal acts and the other sources have no such lines.
- The identity lines (`Dokument`, `Herausgeber`, `Gilt für`, `Teil`) are in German because the sources are; whether jurisdiction belongs in the identity of a table unit is a choice to confirm.
