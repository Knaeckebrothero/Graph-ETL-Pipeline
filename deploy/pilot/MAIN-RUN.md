# The main run of A0: cells, units, order and settings

**Status: prepared on 10 December 2026. Nothing has run.** The settings marked "default" below are what the code and the configuration hold now; on 10 December the author said to run with them as they are.

The main run is the construction run that counts: the fixed agent A0 fills one graph per cell from the same 476 source units. The bundle of this folder (`pilot.py`, `start.sh`) and the driver (`experiments/harness/lane/drive.py`) are the ones of the pilot and of the test passes on the university server; this file says what is different for the main run.

## The cells

Four schemas, two database types, three replications: 24 cells, in [`cells.main.json`](cells.main.json). The file is chosen with the environment variable `PILOT_CELLS`, which the bundle and the driver both read; without it they take `cells.json`, the nine cells of the pilot.

| Schema | Property graph | RDF |
|---|---|---|
| S4 curated | `pilot-a0-s4-pg-r1`, `-r2`, `-r3` | `pilot-a0-s4-rdf-r1`, `-r2`, `-r3` |
| S3 flat | `pilot-a0-s3-pg-r1`, `-r2`, `-r3` | `pilot-a0-s3-rdf-r1`, `-r2`, `-r3` |
| S1 raw triples | `pilot-a0-s1-pg-r1`, `-r2`, `-r3` | `pilot-a0-s1-rdf-r1`, `-r2`, `-r3` |
| S2 induced | `pilot-a0-s2-pg-r1`, `-r2`, `-r3` (off) | `pilot-a0-s2-rdf-r1`, `-r2`, `-r3` (off) |

- **Names.** `pilot-` is the bundle's prefix (the bundle refuses any other), `a0` the agent, then schema, database type and replication.
- **The six S2 cells are switched off.** The S2 declaration in the repository is the pilot's rehearsal reply, not the schema that counts. They are switched on (`"enabled": true`) once the induction run under the hashed text has given that schema.
- **Ports** of the cells' tool wrappers: 28201 to 28254, one per cell, as in the file.
- **Not in this file:** the cells of Thesis B. Its draft (`cfb9a7d`) names its own agent configuration per cell, which the driver does not read yet.

## The units and their order

Every cell goes through the same 476 units in the same order: the held-out, development, canary and twin units of the frozen sample (`experiments/sample/frozen/manifest.csv` in the main checkout, SHA-256 `17c47020…5df9a9e`).

- **The order** is `experiments/sample/frozen/run_order.csv` in the main checkout: the units sorted by the SHA-256 of `<SHA-256 of the manifest>:<unit id>`. The seed is the frozen sample itself.
- **The driver** takes it with `--units main`. It refuses to start if the file was not made from the manifest beside it, or if a unit text is missing.
- **The unit texts** are `experiments/sample/out/units/<unit id>.txt` in the main checkout. That folder is not tracked: on a new machine `experiments/sample/cut_units.py` writes it.

## The rounds

Replication by replication (decision on run order and isolation, 4 November 2026): the cells of replication 1, then those of replication 2, then those of replication 3. Inside a round the cells run side by side, one thread per cell; inside a cell the units run one after another, each as its own job with a fresh context.

```bash
export PILOT_CELLS=cells.main.json

# once: build the tool's image (tool, validator, declarations), start the stores, the tool and the wrappers
deploy/pilot/start.sh
# once: the cells' connectors in SRW (a token with the scopes admin and resources:write)
SRW_SETUP_TOKEN=... python3 experiments/harness/lane/setup_cells.py --host 10.42.0.1

# round 1; rounds 2 and 3 the same with -r2 and -r3
python3 experiments/harness/lane/drive.py --label a0-r1 --units main --cells \
  pilot-a0-s4-pg-r1 pilot-a0-s3-pg-r1 pilot-a0-s1-pg-r1 \
  pilot-a0-s4-rdf-r1 pilot-a0-s3-rdf-r1 pilot-a0-s1-rdf-r1
```

A pass that was interrupted goes on with `drive.py --resume <run id>`; stopping a pass is described at the top of `drive.py`.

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
| Time per unit before the driver cancels the job | 900 s (15 minutes) | same file, `driver` | decided (10 December; 3,600 s before). A unit that runs into it counts as crashed: it is run once more and given up after the second time |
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
