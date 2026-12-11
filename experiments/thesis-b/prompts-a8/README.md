# A8: the few-shot template set `A-frozen-v1+fewshot-dev-v1` (draft of 11 December 2026)

Thesis B's configuration A8 (`agent-configs/A8-v1.json`, block prompting, `prompting.examples = dev_set_v1`) runs A0's prompt texts with two to three worked examples from development units and nothing else changed. This folder is the draft of that template set. It is not frozen and has not run: the examples are written against the frozen schema descriptions, and Thesis A's set `A-frozen-v1` (draft 0.10 of 6 December) gets its hashes only after the acceptance pass. A change of a word in A0's texts after this draft is copied here, so that the two sets differ in the examples alone.

## Design

1. **Same texts, one added part.** `construction.system.txt` is A0's `experiments/prompts/templates/construction.system.txt` (draft 0.10) with one section `EXAMPLES` between `SCHEMA` and `WHEN YOU ARE DONE`, which holds the slot `{{examples}}`. The task part (`construction.user.txt`) and the bindings are A0's unchanged and are not copied; the set names them by hash. A diff of the system text against A0's shows the section and nothing else.
2. **The examples are a slot, not text of the template.** Thesis A's rule 3 (no word of the domain in a template or a binding; `test_prompts.py`) holds for the template: the examples are filled per cell like the schema description, from `examples/<treatment>/<arm>.txt`. The template's hash is therefore domain-free; the examples' hash is recorded beside it (`run_start.prompt_sha256["examples.construction.<treatment>.<arm>"]`), and the filled prompt's hash as for every cell.
3. **Between the four schema variants two slots differ, not one.** Rule 1 of A0's set (only `{{schema_description}}` differs between variants) becomes: only the schema description and the examples differ, because a worked example shows statements in the schema's own labels and properties. The examples of the four variants rest on the same development units and show the same facts, so that the variants differ in the schema and in nothing else the agent is shown.
4. **Examples from development units only** (A8-v1 notes; EX-16): never from pilot, held-out or canary units. Three units, one per stratum of the development bucket that the construction runs see, chosen once and named below. The example shows the unit's header lines and the passage, then the writes an agent would send (statement, passage, locator) and the tool's answer. Nothing a model could not derive from the unit and the schema goes in.
5. **One knob.** Decoding, tooling, budgets and the task part stay A0's. What changes between A0 and A8 is `prompting.examples` (`none` → `dev_set_v1`); the agreement's one-knob rule holds (agreement 4.1).
6. **Leakage.** The three example units stay in the development bucket and are, by the sample rules, no part of the main sample's held-out draw. Whether the main sample reuses development units is Thesis A's sample rule; if it does, the three are excluded from A8's cells and the exclusion is logged in `deviations.md`.

## The three example units (proposal)

| Stratum | Unit | Source | Why |
|---|---|---|---|
| numeric tabular | `u033a6b4a5a7b` | frankfurt-abfallgebuehrensatzung-2024, section 6 paragraph 1 | a fee table: amounts, units of measure, a datatype the validator checks |
| free text | `u56d490861844` | frankfurt-abfallgebuehrensatzung-2024, section 7 | a short statute section (858 bytes) with the beginning and end of an obligation: the circumstances of a statement (from when to when, for whom, under which condition) |
| tabular-categorical | `u09da360aac46` | avv-workbook, rows 1101 to 1120 | codes and categories: entities used again rather than stored twice |

Three, the upper bound of A8-v1 ("2 to 3 examples"), one each for the three strata of the development bucket that hold statements of the kind the schemas model; the fourth stratum (catalogue, eight product entries) gets no example, because three is the bound and its units are the most uniform. If the free-text section 7 turns out to hold no condition when the examples are written, the next free-text development unit in unit-id order with one takes its place, and this table says so.

## Example file format (`examples/<treatment>/<arm>.txt`)

Plain text, one block per example, filled into `{{examples}}` as it stands:

```
EXAMPLE 1 (a table of amounts)
Unit:
  <the unit's header lines and the passage the writes rest on, copied exactly>
Writes an agent sent, and what the tool answered:
  statement: <one statement in the arm's language, in the schema's labels and properties>
  passage: <the words of the unit the statement rests on>
  locator: <section or row>
  answer: stored
  statement: ...
  answer: rejected: <the message as the tool gives it>, then the corrected statement and: stored
```

Every statement in an example is run against the treatment's schema on an empty graph with the database tool before the file is frozen, so that an example never shows a write the validator would reject. The file's hash goes into the run record.

## What is in this folder today

- `construction.system.txt`: A0's draft 0.10 with the `EXAMPLES` section. Slots: `arm_binding`, `schema_description`, `examples`, `max_rows_shown`, `max_self_corrections`.
- `examples/`: empty until the schema descriptions are frozen (Thesis A's v2 declarations, December); then one file per treatment and arm of the property-graph cells first.

## What is still to decide, with Thesis A

- Whether the driver fills `{{examples}}` as a slot (the driver's `fill()` takes the values per cell; one more value) or whether the examples are rendered into the schema description by the renderer. Thesis B prefers the slot: the schema description stays the renderer's, and the examples' hash stays apart.
- The set id as the run record names it: `A-frozen-v1+fewshot-dev-v1` (A8-v1.json). The construction system text's hash differs from A0's; the task part's and the bindings' hashes are A0's.

Hashes by Thesis A's rule (`prompts.py canonical`: line feeds, no trailing white space, one line feed at the end), state of 11 December: A0's `construction.system` (draft 0.10) `6c76691bee7770d9…`, this set's `construction.system` `536331fc9785f727…`. A diff of the two files is the `EXAMPLES` section alone (seven lines); his domain-word check (`test_prompts.py`) passes on this text.
