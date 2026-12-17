# The thesis job

What the driver (`lane/drive.py`) sends to SRW for one source unit, as one file. Together with the expert (`../expert/`), the workspace image (`../workspace/`), the SRW release and the prompt texts, it is everything SRW is told. Its hash goes into `pass.json` (`job`) and into every line of `jobs.jsonl` (`job_sha256`).

```bash
python3 experiments/harness/job/job.py hash    # the hash, the slots, the hash of the file
python3 experiments/harness/job/job.py show    # the job with its slots open
python3 -m pytest experiments/harness/job -q
```

## What is in `construction.json`

| Part | Value | Decided |
|---|---|---|
| Lane | `stateless`, no phases | proof of concept, 16 November |
| Network | `no-internet` | 4 November (isolation), confirmed 4 December |
| Workspace | template `thesis-workspace` (`../workspace/`) | 4 December |
| Model | `DeepSeek-V4.1-Flash` on the station, temperature 0.2, top-p 1.0, reasoning effort high, several tool calls per reply | 11 to 22 November; parallel calls 3 December |
| Switches | memory, verification, curator, scholar, delegation, auxiliary off; autonomy full; `sudo` blocked | proof of concept and pilot |
| SRW's limits | 200 tool calls, 250 model calls, 3 plain replies in a row | 24 November |
| Driver | deadline 3,600 s per unit, stop at 40 million tokens, report above 12 million | 23 and 24 November; the deadline was 900 s on 10 and 11 December, then 3,600 s again |

The limits are no longer options of the driver: a pass runs one hashed job, and a different limit is a different file (a new `version`).

**The anchor's job file** (`anchor-gemma-4.json`, 11 December 2026): `construction.json` with only the model and what Gemma 4 needs changed; its `note` says what and why. The passes of the anchor run with it (`deploy/pilot/lanes.main.json`).

**The second anchor's job file** (`anchor-glm-5.3-flash.json`, 17 December 2026): `construction.json` with the model GLM-5.3-Flash in NVIDIA's 4-bit version and A0's values, the output cap named because the framework's value for this model is another one. The passes are in `deploy/pilot/lanes.glm.json`.

**Test files of other models** (`test-<model>.json`, 8 December 2026): `construction.json` with only the model and what that model needs changed, for timing passes (`drive.py --job test-gemma-4-moe.json ...`). Nothing in them is decided; each file's `note` says what differs and why. A pass records the file it ran in `pass.json`, and `--resume` takes that file again.

## Slots

A string that is exactly `"{{name}}"` is filled for every job, with a value of any JSON type:

| Slot | Filled with |
|---|---|
| `project_id` | the cell's SRW project |
| `graph_connector_id` | the cell's MCP connector `graph` (the database tool); to set up with the connectors |
| `run_query_connector_id` | the cell's credentials connector with `RUN_QUERY_URL` and `RUN_QUERY_KEY`; to set up with the connectors |
| `experiment` | run id, cell, unit, position of the unit, label of the pass |
| `unit_text` | the task part of the prompt (the unit) |
| `fixed_text` | the fixed part of the prompt (task, schema description, tool) |
| `expert` | the inline expert of `../expert/` |

The two connector slots are placeholders until the connectors of the university server are set up. Today the driver fills them from `setup/<cell>.json` (`mcp_id`, `env_id`), as written by `lane/setup_cells.py`.

## What a single job received

The hash above is the same for every job of a pass. What one job actually got is in SRW's **run record** of that job (since SRW 0.5.0): the configuration as asked for and as resolved, the software and the connectors of every start, the network, and every system message and tool list the model received. The driver downloads it after every job, byte for byte, as `srw/<job>.run-record.json`, checks its digest, and writes digest and result into `jobs.jsonl` (`run_record`). With the database snapshot after every unit, that is what a run needs to be reproduced.
