# SRW's side of the 6 and 8 December passes, read through the API (10 Dec 2026)

Thesis B has no shell on the university server yet (the Cockpit login is not a host login; asked Thesis A on 10 Dec), so the records of Thesis A's report of 8 December were read through SRW's API instead: a personal access token with the scope `jobs:read` only, project `knowledge-graph`, SRW 0.6.0. The database tool's records (`records/<pass>/<cell>.jsonl`, `warnings.jsonl`) and the driver's `pass.json` / `jobs.jsonl` are files on the host and were not reachable; the converter therefore has not run on these passes. What the API gives is SRW's half: the job list with `context.experiment` (run id, label, cell, unit, attempt), each job's run record (`/api/projects/<id>/run-records`, 863 records, 140 shared texts), its model requests (`/api/jobs/<id>/llm-requests`, 100 per page) and the audit step count.

## Jobs per pass, as SRW holds them

| Pass (label) | Jobs | Completed | Cancelled | Model calls | Tool calls in replies | Input tokens | Output tokens |
|---|---|---|---|---|---|---|---|
| accept-20261206 | 114 | 109 | 5 | 1,456 | 2,682 | 49.1 M | 2.37 M |
| accept2-20261208 | 118 | 109 | 9 | 1,571 | 2,684 | 51.6 M | 2.23 M |
| gemma-20261208 | 108 | 108 | 0 | 1,444 | 1,436 | 29.3 M | 1.44 M |
| gpt-20261208 | 108 | 108 | 0 | 1,356 | 1,693 | 22.9 M | 0.74 M |
| load-ds-20261208 | 188 | 188 | 0 | 2,396 | 4,336 | 82.8 M | 3.05 M |
| load-gemma-20261208 | 93 | 93 | 0 | 1,440 | 1,432 | 32.5 M | 1.44 M |
| load-gpt-20261208 | 127 | 127 | 0 | 1,543 | 1,962 | 27.1 M | 0.78 M |
| check-* (five single units), stoptest (2) | 7 | 7 | 0 | 68 | 81 | | |

Per cell: `srw-side-summary-2026-12-10.csv` beside this note (pass, cell, jobs, completed, cancelled, units, model calls, tool calls, audit steps, input / cached / output tokens).

## What agrees with Thesis A's report of 8 December

- Completed units per pass: 108 on nine cells in accept2 (109 completed jobs = 108 units + the rerun of the unit cancelled on purpose, `pilot-s4-pg` unit 2; 9 cancelled jobs = that one, the stop test and the driver-kill test), 108 / 108 for Gemma and GPT, 188 / 93 / 127 in the load test. No crashed job in any 8 December pass.
- GPT-6.2 Sol timing pass: 22.9 M input tokens, 0.74 M output tokens, as reported ("22.9 million input tokens (mostly cached) and 0.7 million output tokens").
- Gemma: one tool call per reply (1,444 model calls, 1,436 tool calls), as reported for the server's vLLM.
- `pilot-s4-pg-a6` (Thesis B's log-only cell): 12 units completed in each of the three 8 December passes.
- Models on the wire, from the job records: `DeepSeek-V4.1-Flash` (425 jobs), `gpt-6.2-sol` (236), `gemma-4-moe` (202). The GPT jobs carry no temperature and no top-p in `config_override.llm` (D11).
- The 6 December acceptance pass: 5 cancelled jobs, the five that "never started" in his table.

## What the API does not give

The write counts and the validator's verdicts (his table of the A6 cell: 93 / 121 / 134 writes stored, 17 / 31 / 6 rejected) are the database tool's record, not SRW's. They, and the wrapper's refusals in the audit detail, come with the shell on the server. The run records are saved under Thesis B's scratch copy only; nothing of them is in the repository.

## Thesis B's log-only cell (`pilot-s4-pg-a6`) on the three 8 December passes, SRW's side

Per unit in `a6-cell-srw-side-2026-12-10.csv` (pass, unit, status, model, model calls, tool calls in replies, calls of the graph tool, time in the model, median call, tokens). Summed:

| Pass (model) | Units | Model calls | Tool calls in replies | Of them graph tool | Time in the model per unit, median / max | Input tokens | Output tokens |
|---|---|---|---|---|---|---|---|
| accept2 (DeepSeek V4.1 Flash) | 12 (+1 cancelled on purpose) | 137 | 265 | 226 | 70 s / 217 s | 3.55 M | 0.19 M |
| gemma (Gemma 4 26B A4B) | 12 | 166 | 165 | 153 | 135 s / 665 s | 2.99 M | 0.16 M |
| gpt (GPT-6.2 Sol) | 12 | 157 | 202 | 111 | 148 s / 492 s | 2.65 M | 0.08 M |

The other tools the agent called on this cell in accept2: `read_file` (18), `job_complete` (12, one per unit), `list_files` (5), `shell_execute` (3), `write_file` (1). The graph-tool calls here are SRW's count of calls the model asked for; how many the wrapper refused and what the validator said of each is in the database tool's record (his table: 93 / 121 / 134 writes stored, 17 / 31 / 6 rejected). GPT asked for about half the graph-tool calls of DeepSeek on the same units and stored more writes (134 against 93): more writes per statement, which is what the evaluation has to look at, not a quality figure.
