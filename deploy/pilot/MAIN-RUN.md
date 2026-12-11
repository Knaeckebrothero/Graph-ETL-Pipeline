# The main run: cells, lanes, units, order and settings

**Status: prepared on 10 and 11 December 2026. Nothing that counts has run.** The settings marked "default" below are what the code and the configuration hold now; on 10 December the author said to run with them as they are.

The main run is the construction run that counts: an agent fills one graph per cell from the same 476 source units. The fixed agent A0 has 24 cells; the anchor Gemma 4 and Thesis B's configurations have theirs beside them. The bundle of this folder (`pilot.py`, `start.sh`) and the driver (`experiments/harness/lane/drive.py`) are the ones of the pilot and of the test passes on the university server; this file says what is different for the main run.

## The cells

The cells that count are in [`cells.main.json`](cells.main.json): 76, one graph each. The file is chosen with the environment variable `PILOT_CELLS`, which the bundle, the driver and the lane runner read; without it they take [`cells.json`](cells.json), the test cells.

| Cells | What | How many |
|---|---|---|
| `pilot-a0-<schema>-<pg or rdf>-r<1 to 3>` | the main run of the fixed agent A0: four schemas, two database types, three replications | 24 |
| `pilot-gemma-<schema>-<pg or rdf>-r<1 to 3>` | the same 24 for the anchor Gemma 4 | 24 |
| `pilot-tb-a1-<schema>-pg-r<1 to 3>` | Thesis B, GPT-6.2 Sol, property graph | 12 |
| `pilot-tb-a6-<schema>-pg-r<1 to 3>` | Thesis B, the log-only cell on A0's model (`"mode": "log_only"`) | 12 |
| `pilot-tb-a3-<schema>-pg-r1` | Thesis B, MiniMax M4, best effort | 4 |

- **Names.** `pilot-` is the bundle's prefix (the bundle refuses any other). Then who runs the cell, the schema, the database type and the replication.
- **The S2 cells** run on the schema of the induction of 10 December 2026 (`schemas/treatments/S2-induced/`).
- **Thesis B's cells** come from its `cells-thesis-b.draft.json` (branch `thesis-b/f3-spec`): the configurations, schemas and modes are its own; the ids and ports were set here. Its job files are read from its checkout (`validator_checkout`).
- **Ports** of the cells' tool wrappers: 28201 to 28254 (A0), 28301 to 28354 (Gemma), 28401 to 28464 (Thesis B), one per cell, as in the file.
- **Not in the file yet:** the second anchor (GLM-5.3-flash) and Thesis B's Qwen cells. Both models run on hardware that A0's model and Gemma occupy, so their cells are added when those lanes have ended. A change of the cells file makes the tool start again, so it is only made while no pass is running.
- **The file is marked `"protected": true`.** `reset.sh`, `stop.sh --delete-data` and `smoke.sh` act on every cell of a file; for a protected file they refuse, unless `PILOT_ALLOW_PROTECTED=1` is set.

**The test cells** (`cells.json`, 29): the nine of the pilot, the sixteen of the load test of 8 December and four more on the property graph. Nothing in them counts. The bundle serves one cells file at a time, so a test pass and a pass that counts never run side by side.

## The units and their order

Every cell goes through the same 476 units in the same order: the held-out, development, canary and twin units of the frozen sample (`experiments/sample/frozen/manifest.csv` in the main checkout, SHA-256 `17c47020…5df9a9e`).

- **The order** is `experiments/sample/frozen/run_order.csv` in the main checkout: the units sorted by the SHA-256 of `<SHA-256 of the manifest>:<unit id>`. The seed is the frozen sample itself.
- **The driver** takes it with `--units main`. It refuses to start if the file was not made from the manifest beside it, or if a unit text is missing.
- **The unit texts** are `experiments/sample/out/units/<unit id>.txt` in the main checkout. That folder is not tracked: on a new machine `experiments/sample/cut_units.py` writes it.

## The lanes

A lane is what one backend carries at a time. Its steps run in order, the passes of one step side by side; the three lanes run side by side, 24 cells at a time. The plan is [`lanes.main.json`](lanes.main.json), the runner `experiments/harness/lane/lanes.py`.

| Lane | Steps, in order | Job file |
|---|---|---|
| `deepseek` (the station) | A0 round 1, round 2, round 3 (8 cells each); then Thesis B's log-only cells, replications 1 and 2 (8), then 3 (4) | `construction.json` |
| `gemma` (the GPUs) | the anchor, replication 1, 2, 3 (8 cells each) | `anchor-gemma-4.json` |
| `api` | Thesis B's GPT-6.2 Sol cells, replications 1 and 2 (8); then replication 3 (4) side by side with its MiniMax M4 cells (4) | Thesis B's `construction-a1.json`, `construction-a3.json` |

- **A0 goes replication by replication** (decision on run order and isolation, 4 November 2026). Inside a pass the cells run side by side, one thread per cell; inside a cell the units run one after another, each as its own job with a fresh context.
- **The anchor runs beside the main run,** not after it (the author's word of 11 December 2026): the two use different hardware.
- **One pass is one job file is one model.** The runner starts `drive.py` once per pass.

```bash
export PILOT_CELLS=cells.main.json PILOT_BIND=10.42.0.1 PILOT_HOST=10.42.0.1

# once: build the tool's image (tool, validator, declarations), start the stores, the tool and the wrappers
deploy/pilot/start.sh
# once: the cells' connectors in SRW (a token with the scopes admin and resources:write)
SRW_SETUP_TOKEN=... python3 experiments/harness/lane/setup_cells.py --host 10.42.0.1

# what every lane would do next, nothing started
python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.main.json --list

# one service per lane
for lane in deepseek gemma api; do
  systemd-run --user --unit "lane-$lane" --working-directory="$PWD" \
    --setenv=PYTHONUNBUFFERED=1 --setenv=PILOT_CELLS=cells.main.json --setenv=PILOT_BIND=10.42.0.1 --setenv=PILOT_HOST=10.42.0.1 \
    /usr/bin/python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.main.json "$lane"
done
journalctl --user -u lane-deepseek -f
```

- **To stop a lane gently:** `systemctl --user kill -s SIGINT --kill-whom=main lane-<name>`. No cell starts another unit, the units under way run to their end, the runner ends.
- **To take a lane up again:** the same `systemd-run` line. A pass that has ended is left alone (`run/lanes/<label>.done`), one that was interrupted goes on with `drive.py --resume`, the rest starts.
- **A pass that ends with an error stops its lane.** The other lanes go on.

**A rehearsal on test cells** has the same three lanes with the twelve pilot units per cell ([`lanes.test.json`](lanes.test.json)): start the bundle without `PILOT_CELLS`, then `lanes.py deploy/pilot/lanes.test.json <lane> --tag <a name for this rehearsal>`, afterwards `deploy/pilot/reset.sh <name>`.

## Before the first round: what has to be in place

| What | How to see it |
|---|---|
| The two checkouts at the commits meant for the run | `git log -1` in each; `start.sh` prints the commit of the tool and of the validator, and writes both into `run/BUILD_INFO.json` |
| The validator checkout (`validator_checkout` in the cells file) at the commit meant for the run | as above. The bundle records it; the validator the run used is the one named there |
| The frozen sample and the run order | `python experiments/sample/run_order.py --check` in the main checkout |
| The 476 unit texts | the driver checks them at the start of a pass |
| The prompt texts | `python experiments/prompts/prompts.py hashes` prints one hash per text; `experiments/prompts/hashes.json` holds those of 10 December. The driver writes the filled prompts of every unit into the pass folder |
| Empty graphs in the cells of the round | the tool's health and size answer; a new cell starts empty |
| The station's stack | the driver writes its id into `pass.json` at the start and at the end of a pass |

## The settings

Where "status" says default, the value is what the code or the configuration holds today and nobody has decided it for the main run.

| Setting | Value | Where it is set | Status |
|---|---|---|---|
| Model, reasoning, temperature, top-p | DeepSeek-V4.1-Flash, reasoning level high, 0.2, 1.0, parallel tool calls on | `experiments/harness/job/construction.json` | decided (13 and 22 November) |
| Tool calls per unit | 200 | same file, `limits` | decided (24 November) |
| Model calls per unit | 250 | same file, `limits` | from the pilot |
| Plain replies in a row before a unit ends | 3 | same file, `limits` | from the pilot |
| Tokens per unit: stop, report | 40 million, 12 million | same file, `driver` | from the pilot |
| Time per unit before the driver cancels the job | 3,600 s (60 minutes) | same file, `driver` | decided (11 December; it was 900 s on 10 and 11 December and 3,600 s before, and nothing that counts ran with 900 s). The same in the anchor's and in Thesis B's job files. A unit that runs into it counts as crashed: it is run once more and given up after the second time |
| Output cap per model call | not set by the job; SRW's setting for the model applies (the pilot sent 65,536) | SRW on the server | **open: read the value on the server** |
| Corrections of one write named to the agent | 2 | `drive.py`, slot `max_self_corrections` | decided (write protocol of 15 November) |
| Rows of a query shown to the agent | 200 | the tool's default `max_rows`; slot `max_rows_shown` | default |
| Time limit of one statement | 60 s | the tool's default `timeout_s` | default, never chosen |
| A large delete | reported from 25 elements on, not refused | `warn_deleted` in the cells file | default |
| Order of the units | one order for every cell, from the frozen sample (above) | `run_order.csv`, `--units main` | default (the decision asks for a seeded order; the way of seeding is new) |
| A crashed unit | run once more from the graph before it; after a second crash given up and the graph set back | `experiments/harness/lane/cell_loop.py` | decided (4 November, amended 17 November) |
| What counts as a crash | a fault of the machinery only: the driver failed, the job could not be created or did not start, it ended in a way nobody asked for, the driver's time limit ran out, or the tool reported a fault. A unit that the agent's own limits ended is no crash | same file | default |
| Snapshots | the whole graph written out and hashed after every unit; all are kept | the tool, `snapshot_dir` | default |
| Network of a job | none except the model and the cell's tool | job file, `network_tier: no-internet` | decided (4 December) |
| Resources of a job | 2 CPUs, 4 GiB of memory, 10 GiB of disk | `experiments/harness/workspace/template.yaml` | decided (4 December) |
| What a repeated write gets | "already present", in both database types (property graph since 10 December) | the tool | write rule CS7 |
| The validator's mode | reject | cells file (`mode`, default) | decided |

## What the run writes

As in the pilot: `deploy/pilot/run/lane/<run id>/` with `pass.json` (cells, units, limits, job, expert, the station's stack), `jobs.jsonl` (one line per unit and cell), the filled prompts and SRW's records of every job; the tool's records in `deploy/pilot/run/records/` (one file per cell, the snapshots, `warnings.jsonl`).
