# Thesis B deliverables for F3 (13 Nov 2026)

Specifications that Thesis B contributes to the shared experiment: the instrumentation schema, the agent configurations, and the A0 proposal. Each item names the open point of the demarcation agreement (Draft 1h / reply Draft 1i) it answers. Source of truth is Thesis B's own repository (`kgbench`); this folder carries the copies that Thesis A reviews and the harness implements.

| Deliverable | Open point | Prose | Machine-readable | Check (in kgbench) |
|---|---|---|---|---|
| Instrumentation specification `kgc-trace/1`, **version 1.1** (carries `shared-minimum-log/1` under Thesis A's names) | 4, 12, 20 b; agreement 4.3 | `event-schema-v1.md` | `kgc-trace-v1.1.schema.json` | `kgbench trace-export <run> --validate --shared-minimum <schema>` |
| Agent configurations A0 to A10, pre-selection A1/A2/A6, **frozen 21 Nov** (A0 self-hosted since 20 Nov) | 3, 18 | `agent-configs.md` | `agent-configs/A*.json`, `agent-config.schema.json` | `kgbench configs-check` |
| A0 baseline proposal (model, decoding, tools, prompts, budgets, parameters the harness must expose) | A0 agreed | `a0-baseline-proposal.md` | `agent-configs/A0-v1.json` | — |
| A0 prompt template, construction role (slot list, per-arm binding, hash rule, A8 variant) | A0 agreed (templates: both, F3) | `a0-prompt-templates-proposal.md` | — | ids and hashes recorded at F3 |
| Indicator mapping against Thesis A's ten populatability components | 13 | `indicator-mapping.md` | — | confirmed in the Eval 2 reading |
| Eval 2 second reading (done 21 Nov: 31 cards, 0 blockers, 9 fixes, 6 notes) | 15 | `eval2-review-checklist.md` | — | rows go into Thesis A's change log |
| Example trace in `kgc-trace/1.1` (one kgbench prototype run; cell labels are placeholders, see `shared-minimum-review.md` §3) | 4 | — | `sample.kgc.jsonl`, `sample-cell.placeholder.json` | `validate_trace.py`, Thesis A's `validate_log.py` |
| Checker: schema plus cross-record rules (ordering, counts, stable `item_id`, Thesis A's `attempt_id` form, rejections on reject, `call_id` links); `--shared-minimum` also runs Thesis A's schema and cross-record rules | 4, 12 | — | `validate_trace.py` | `pip install jsonschema` |
| Review of `shared-minimum-log/1`: the six departures, the field map 1.0 to 1.1, where kgbench needs a cell file, four small requests to Thesis A | agreement 4.3 | `shared-minimum-review.md` | — | — |
| **Shared harness validator**, version 0.4.0 (0.2.0 of 15 Nov, 0.3.0 of 25 Nov, batch rule of 11 Dec; agreement 3.2, Thesis B's since 14 Nov): Thesis A's common-scope rule list v0.2 of 15 Nov (CS1, CS3, CS4 at the write; CS1 to CS7 on the export), treatment scope from `schemas/treatments/*/declaration.json` under its enforcement (Rule 5), the checker for Thesis A's database tool (`check(changes, lookup)`), reject and log-only, `insert_attempt` fields and `run_end.global_validator`; what still needs Thesis A is in its README §7 | validator (3.2), P.3, P.4, P.9 | `validator/README.md` | `validator/*.py`, `validator/changes.schema.json`, `validator/canonical.schema.json` | `python3 -m pytest experiments/thesis-b/validator/tests` (52 tests with Thesis A's schemas checked out, 45 without) |
| Thesis B reply to the demarcation agreement Draft 1h (Draft 1i, supersedes 8 Nov) | 1 to 20 | `reply-draft-1i.md` | — | — |
| Freeze decisions and open items of 13 Nov | — | `DECISIONS-2026-11-13.md` | — | — |
| Written confirmations for the signature of Draft 1i (six items, three corrections) | — | `CONFIRMATIONS-2026-11-13.md` | — | — |
| Deviation table (agreement 4.6, F.7; read by card X.4) | — | `deviations.md` | — | — |
| Converter from Thesis A's run records (lane pass, database tool record, SRW audit) to one kgc-trace/1.1 file per cell; verified on pilot pass 2 (24 Nov, eight cells, 0 errors) | 4, 12; F.2 | docstring of the script | `convert_pilot_records.py` | `python -m pytest experiments/thesis-b/tests` |
| Thesis B's cells (A1, A2, A6 guaranteed, A3 best effort, on S1 to S4, property graph) in the shape of `deploy/pilot/cells.json`, draft of 3 Dec, revised 10 Dec | 4.1, F.9 | — | `cells-thesis-b.draft.json` | — |
| Job files for `drive.py --job`: Thesis A's `construction.json` with only the model changed (A1 gpt-6.2-sol, A2 Qwen row, A3 MiniMax-M4); hashed with his `job.py` | 4.1, 4.5 | `note` of each file | `job/construction-a1.json`, `construction-a2.json`, `construction-a3.json` | — |
| Settings of Thesis B's cells in the harness's terms (job file, cells.json, driver slot, catalog rows); the prompt texts are A0's for all but A8 and A9 | 4.1, 4.5 | `run-settings-thesis-b.md` | — | — |
| A8's few-shot template set (draft, not frozen): A0's construction system text with an `EXAMPLES` section and the slot `{{examples}}`, examples per treatment and arm from three development units | 4.1; A8-v1 | `prompts-a8/README.md` | `prompts-a8/construction.system.txt` | — |
| Notes: SRW's side of the 6 and 8 December passes read through the API (counts per pass and cell, the A6 cell) | — | `notes/srw-api-crosscheck-2026-12-10.md` | `notes/*.csv` | — |

Decisions the harness owner has to make for the schema to be implementable (see `event-schema-v1.md`):

1. A stable `item_id` across self-corrections of the same fact candidate (in `shared-minimum-log/1` since 14 Nov).
2. `attempt_id` keeps Thesis A's form `{run_id}-s{step}-a{n}`; `item_id` is its own field on every insert attempt (agreed 13/14 Nov; replaces Thesis B's earlier `{run_id}:s{step}:{item_id}:r{retry}`).
3. Validator rejections carry `rule_id`, `element`, `expected`, `found`.

Decision of 14 Nov 2026 (agreement version 1.0, 3.1/3.2): the harness validator moved from Thesis A to Thesis B. Thesis B builds it (`validator/`); Thesis A fixes what it checks (common-scope rule list of the technique, constraints of each realisation) and builds the handover point in the write tools. Frozen at F4 (23 Nov) with Thesis A's rule list.

11 Dec 2026: validator 0.4.0 (D14): Thesis A's batch rule of 10 Dec (`validator-batch-rule`, f696e84) taken over as it stands; a batch from one relationship pattern passes, only an ambiguous end is rejected; what the rule lets through is in `validator/README.md` section 5 point 7. The freeze moves from 12d2c18 to 0.4.0 (tag `validator-0.4.0-freeze`). Context window written down (D15, `run-settings-thesis-b.md`): 400,000 for A0's and A1's rows in the records of 8 Dec, Qwen and MiniMax-M4 rows asked for the same.

10 Dec 2026: Thesis A's second acceptance pass on the university server (8 Dec, SRW 0.6.0, 108 units on nine cells, 0 crashes; A6 log-only cell complete in three passes) confirms the `gpt-6.2-sol` row and that it takes no sampling controls (D11). The validator commit frozen for the main runs is 12d2c18 (code of 4394998, version 0.3.0; tag `validator-0.3.0-freeze`), to be re-frozen once the write rules 1.0 exist. The cells draft carries A1-v2, the four A3 cells and the job file per cell; `job/` holds the three job files.

6 Dec 2026: A1 moves to GPT-6.2 Sol (`agent-configs/A1-v2.json`, deviations D11); the API model of 17 Nov replaces GPT-6.1 Sol before any run of A1. A3 moves to MiniMax M4 (`A3-v2.json`, D12), a fourth model family in place of the Gemini 4 candidate; best effort as before. Nothing else in the set changes.

16 to 21 Nov 2026: the validator runs inside Thesis A's tool since 16 Nov (26 tool tests); the configurations are frozen; A0 is served on Thesis A's DGX; the Eval 2 reading is done; see `DECISIONS-2026-11-13.md` (section 16 to 21 Nov) and `deviations.md`.

15 Nov 2026: Thesis A delivered the rule list v0.2, the database tool with its handover point (`experiments/harness/dbtool/checker.py`) and three new write-record fields of the shared log (`evidence`, `element_ids`, `already_present`). Thesis B confirmed the fields, carries them in kgc-trace/1.1 (sample re-exported, 0 errors in both checkers) and rebuilt the validator to the tool's `check(changes, lookup)` interface (`DECISIONS-2026-11-13.md`, section 15 Nov).

Decisions of 12/13 Nov 2026:

- A0 = DeepSeek V4.1 Flash through the DeepSeek API (alias `deepseek-flash`, served version DeepSeek-V4.1-Flash-1017), thinking mode enabled, effort high proposed; Thesis A adds the catalog row; A0 runs on SRW's openai-chat path, not on the Claude-Code image. No fallback model (Claude Sonnet 5.5 is the drafting family).
- A1 = `gpt-6.1-sol` on Thesis B's own key. Temperature and top-p cannot be set for this model, so A1 deviates from EX-10 by necessity; every call records `temperature: not_exposed`, `top_p: not_exposed` and the reasoning effort actually sent (`high`, the same effort level as A0's thinking mode).
- A2 = Qwen 3.8 27B on the university GPU. A3 (Gemini 4 family) stays in the list as best effort.
- All other configurations share A0's decoding (temperature 0.2, top-p 1, one seed per replication).
- Harness commitments accepted: stable `item_id`, Thesis A's `attempt_id` form with `item_id` beside it, validator rejections with `rule_id`, `element`, `expected`, `found`.

## Checking a trace

```bash
pip install jsonschema
python3 experiments/thesis-b/validate_trace.py experiments/thesis-b/sample.kgc.jsonl \
    --shared-minimum experiments/log-schema/shared-minimum-log.v1.schema.json     # 0 errors (kgc-trace/1.1), 0 errors (shared minimum)
python3 experiments/log-schema/validate_log.py experiments/thesis-b/sample.kgc.jsonl  # Thesis A's own checker: 0 errors
```

State on 14 Nov 2026 (version 1.1): the sample passes both checkers. The 59 records Thesis A's checker counts as
"extension" are Thesis B's `tool_call`, `item`, `reconciliation`, `intake` and `gap_trigger` records. The cell labels of
the sample (`PG-S4-A0-r1-probe1`, S4, PG, the unit's manifest row) are placeholders supplied at export, because the
kgbench prototype run is not a cell of the experiment; `run_start.cell_source` says so. Exported with:

```bash
kgbench trace-export runs/<run> --out experiments/thesis-b/sample.kgc.jsonl --agent-config-id A0-v1 \
    --cell experiments/thesis-b/sample-cell.placeholder.json --validate --shared-minimum <Thesis A's schema>
```
