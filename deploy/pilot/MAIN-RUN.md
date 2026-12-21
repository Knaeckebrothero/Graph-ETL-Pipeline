# The main run: cells, lanes, units, order and settings

**Status: prepared on 10 and 11 December 2026; the run started on 11 December 2026 at 22:34 with three lanes, and since 12 December a fourth lane runs beside them ("The lanes").** The settings marked "default" below are what the code and the configuration hold now; on 10 December the author said to run with them as they are.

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
- **Not in this file:** the cells of the second anchor, GLM-5.3-Flash. They have a bundle of their own ("The bundle of the second anchor" below).
- **Not in this file either:** Thesis B's cells on Qwen3.8-27B. They have a bundle of their own as well ("The bundle of Thesis B's Qwen cells" below).
- **The file is marked `"protected": true`.** `reset.sh`, `stop.sh --delete-data` and `smoke.sh` act on every cell of a file; for a protected file they refuse, unless `PILOT_ALLOW_PROTECTED=1` is set.

**The test cells** (`cells.json`, 29): the nine of the pilot, the sixteen of the load test of 8 December and four more on the property graph. Nothing in them counts. The bundle serves one cells file at a time, so a test pass and a pass that counts never run side by side.

## The bundle of the second anchor

GLM-5.3-Flash is served on the station after A0's model. Its 24 cells are in [`cells.glm.json`](cells.glm.json): four schemas, two database types, three replications, as for the other anchor; the first replication is the guaranteed one. The file names a bundle (`"bundle": "glm"`), so these cells run beside the cells above without a restart of anything that is running.

| | The bundle without a name | The bundle `glm` |
|---|---|---|
| Cells file | `cells.main.json` | `cells.glm.json`; test cells: `cells.glm-test.json` |
| Containers, network | `pilot-...`, `pilot-net` | `glm-pilot-...`, `glm-pilot-net` |
| The tool's port, the wrappers' ports | 28080, 28201 to 28464 | 28180, 28501 to 28554 (test cells 28601 to 28614) |
| Generated files, keys, records, passes | `run/` | `run-glm/` |
| Plan | `lanes.main-2.json` | [`lanes.glm.json`](lanes.glm.json); test pass: [`lanes.glm-test.json`](lanes.glm-test.json) |
| Job file | `construction.json` and others | `anchor-glm-5.3-flash.json` |

- **The same:** the tool's image (it is built from the same files, so it has the same tag), the validator, the declarations, the prompts, the units and their order, the store images and their memory.
- **On the server it runs from a checkout of its own,** because the checkout of the running lanes is not changed while they run. The main checkout and Thesis B's checkout lie beside it as before.
- **Why not in the cells file above:** a change of that file remakes every container and is refused while any cell has an open unit. On 17 December 2026 six cells of the two stopped lanes had one, and neither model could be used to close them.
- **A script refuses to touch containers that were started from another folder,** so a start without `PILOT_CELLS` in the second checkout does not take the running bundle down.

```bash
export PILOT_CELLS=cells.glm-test.json PILOT_BIND=10.42.0.1 PILOT_HOST=10.42.0.1
deploy/pilot/smoke.sh                                                     # the test cells, then empty again
python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.glm-test.json glm --tag <date>
# then the cells that count
export PILOT_CELLS=cells.glm.json
deploy/pilot/start.sh
python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.glm.json glm        # as the service lane-glm, like the others
```

`run-glm/` needs `srw.env` and `setup/project.json` of the first bundle (the same account, the same SRW project), and the connectors of its cells (`setup_cells.py` with the cells file set).

**The kernel's limit on keys per user: start this bundle without keyrings.** Podman gives every container a kernel keyring, and the server allows an ordinary user 200 keys (`kernel.keys.maxkeys`). The main bundle has 153 containers and this one 49. On 17 December 2026 the first start of the 24 cells stopped halfway with `crun: join keyctl ...: Disk quota exceeded`, which is this limit and not the disk. While all keys are taken, a container of the main bundle that ends cannot start again either. Nothing in the bundle uses the keyring, so it is left out at the start:

```bash
printf '[containers]\nkeyring = false\n' > deploy/pilot/run-glm/containers.no-keyring.conf
export CONTAINERS_CONF_OVERRIDE=$PWD/deploy/pilot/run-glm/containers.no-keyring.conf      # then start.sh or smoke.sh
grep " $(id -u):" /proc/key-users                                                         # keys in use, of 200
```

The variable is needed at every start of this bundle, and for any further bundle beside these two (count two containers per cell and one for the tool). After the start of 17 December 159 keys were in use.

**Do not use `stop.sh --delete-data` on the server with a script from before 17 December 2026,** also not for test cells: it called `podman-compose down -v`, which deletes every volume of the project `pilot`, the graphs of the cells that count included. Since then it deletes the volumes of the chosen cells file only.

## The bundle of Thesis B's Qwen cells

Qwen3.8-27B is Thesis B's configuration A2. It is served on the station after the second anchor, from the published files, with the model's own window of 262,144 tokens. Its 12 cells are in [`cells.qwen.json`](cells.qwen.json): four schemas, property graph, three replications, in the order of Thesis B's GPT-6.2 Sol cells in `cells.main.json`. The file names a bundle (`"bundle": "qwen"`), a third one beside the two above.

| | The bundle `qwen` |
|---|---|
| Cells file | `cells.qwen.json`; test cells: `cells.qwen-test.json` (four, property graph) |
| Containers, network | `qwen-pilot-...`, `qwen-pilot-net`; 25 containers for the 12 cells |
| The tool's port, the wrappers' ports | 28280, 28701 to 28724 (test cells 28731 to 28734) |
| Generated files, keys, records, passes | `run-qwen/` |
| Plan | [`lanes.qwen.json`](lanes.qwen.json): replications 1 and 2 together (8 cells), then replication 3 (4), as for the GPT-6.2 Sol cells. [`lanes.qwen-2.json`](lanes.qwen-2.json): the same two passes in one step, all 12 cells at a time (the station serves the model with 16 places). Test pass: [`lanes.qwen-test.json`](lanes.qwen-test.json) |
| Job file | Thesis B's `construction-a2.json`, read from its checkout: `construction.json` with the model and the reasoning level changed (`xhigh`, the highest level this model has) |

- **Why not in `cells.main.json`:** as for the second anchor. On 21 December 2026 three MiniMax cells have a unit under way since that lane was stopped.
- **The model's row in SRW** carries the name the job file sends, `Qwen3.8-27B`, and the window the model is served with. SRW compacts a conversation at 80 % of it, here 209,715 tokens.
- **What a request carries beside the job file's values** (read on the wire in the test pass of 21 December 2026): a reply cap of 48,333 tokens, which SRW sets from the window (the window less the point of compaction less 4,096 tokens), and `top_k` 20, which SRW sends from its settings for this model family. The job file sets temperature 0.2 and top-p 1.0; the reasoning level goes out as `reasoning_effort: xhigh`.
- **Everything else as for the bundle `glm`:** a checkout of its own on the server, `srw.env` and `setup/project.json` of the first bundle in `run-qwen/`, the connectors of its cells, and a start without keyrings (above).

```bash
export PILOT_CELLS=cells.qwen-test.json PILOT_BIND=10.42.0.1 PILOT_HOST=10.42.0.1
mkdir -p deploy/pilot/run-qwen && printf '[containers]\nkeyring = false\n' > deploy/pilot/run-qwen/containers.no-keyring.conf
export CONTAINERS_CONF_OVERRIDE=$PWD/deploy/pilot/run-qwen/containers.no-keyring.conf
deploy/pilot/smoke.sh                                                     # the test cells, then empty again
python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.qwen-test.json qwen --tag <date>
# then the cells that count
export PILOT_CELLS=cells.qwen.json
deploy/pilot/start.sh
python3 experiments/harness/lane/lanes.py deploy/pilot/lanes.qwen.json qwen      # as the service lane-qwen, like the others
```

## The units and their order

Every cell goes through the same 476 units in the same order: the held-out, development, canary and twin units of the frozen sample (`experiments/sample/frozen/manifest.csv` in the main checkout, SHA-256 `17c47020…5df9a9e`).

- **The order** is `experiments/sample/frozen/run_order.csv` in the main checkout: the units sorted by the SHA-256 of `<SHA-256 of the manifest>:<unit id>`. The seed is the frozen sample itself.
- **The driver** takes it with `--units main`. It refuses to start if the file was not made from the manifest beside it, or if a unit text is missing.
- **The unit texts** are `experiments/sample/out/units/<unit id>.txt` in the main checkout. That folder is not tracked: on a new machine `experiments/sample/cut_units.py` writes it.

## The lanes

A lane is what one backend carries at a time. Its steps run in order, the passes of one step side by side; the lanes run side by side. The runner is `experiments/harness/lane/lanes.py`. The run started on 11 December 2026 from the plan [`lanes.main.json`](lanes.main.json): three lanes, 24 cells at a time. **Since 12 December 2026 the plan in use is [`lanes.main-2.json`](lanes.main-2.json)**, which the table shows: the same eleven passes, with the MiniMax M4 cells as a lane of their own.

| Lane | Steps, in order | Job file |
|---|---|---|
| `deepseek` (the station) | A0 round 1, round 2, round 3 (8 cells each); then Thesis B's log-only cells, replications 1 and 2 (8), then 3 (4) | `construction.json` |
| `gemma` (the GPUs) | the anchor, replication 1, 2, 3 (8 cells each) | `anchor-gemma-4.json` |
| `api` | Thesis B's GPT-6.2 Sol cells, replications 1 and 2 (8); then replication 3 (4) | Thesis B's `construction-a1.json` |
| `minimax` | Thesis B's MiniMax M4 cells (4). In `lanes.main.json` they were the second half of lane `api`'s last step, side by side with GPT-6.2 Sol's replication 3 | Thesis B's `construction-a3.json` |

**Why a second plan file.** On 12 December 2026 at 08:55 the account behind GPT-6.2 Sol ran out of quota. Lane `api` stopped in its first step, every cell after one unit it gave up. The MiniMax M4 cells do not use that account, so they were started the same day at 09:12 instead of waiting for GPT-6.2 Sol's first two replications (the author's decision of that day). Labels, cells, units and job files are those of `lanes.main.json`; only the place of the pass `tb-a3-r1` among the lanes changed. Four lanes can now run side by side, 28 cells at a time.

- **On the server** the checkouts are not changed while a run is under way. The file therefore lies in the untracked run folder, `deploy/pilot/run/lanes.main-2.json` (SHA-256 `259cb521…f2a00e5f`, the same file as the one here). The lanes `deepseek` and `gemma` are the same in both files and keep running as they were started.
- **Lane `api` is started from `lanes.main-2.json` only.** Started from `lanes.main.json`, its second step would start a second driver on the MiniMax M4 cells while their pass is still under way; the driver has no lock against that.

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
- **To stop a lane at once:** the same signal a second time. The drivers end, the jobs under way are left running and their units open. When the lane is taken up again, the driver stops those jobs, closes the units, sets a graph that moved back to its last snapshot, and runs each of those units again from its first attempt. This is the way to pause a lane whose backend does not answer while units are under way: with the gentle stop they would run to their end, crash, and be given up after the second time.
- **To take a lane up again:** the same `systemd-run` line, since 12 December 2026 with `deploy/pilot/run/lanes.main-2.json` in place of `deploy/pilot/lanes.main.json` (for every lane; the lanes are `deepseek`, `gemma`, `api` and `minimax`). A pass that has ended is left alone (`run/lanes/<label>.done`), one that was interrupted goes on with `drive.py --resume`, the rest starts.
- **A pass that ends with an error stops its lane.** The other lanes go on. The driver ends with an error also when one of its cells stopped (`pass.json`: `units_left`), so a cell that stopped is never counted as done.
- **A cell stops after a unit it gave up** (`"stop_on_error": true` in the plan, `drive.py --stop-on-error`). A unit that crashed is run once more; one that crashed twice is given up, and then the cell waits. Reason: when a backend or SRW is down, every unit crashes twice. Without the stop a cell would give up one unit after another, and a unit that was given up is not run again. With it an outage costs each cell one unit.

**A rehearsal on test cells** has the same three lanes with the twelve pilot units per cell ([`lanes.test.json`](lanes.test.json)): start the bundle without `PILOT_CELLS`, then `lanes.py deploy/pilot/lanes.test.json <lane> --tag <a name for this rehearsal>`, afterwards `deploy/pilot/reset.sh <name>`.

## Watching a run

```
PILOT_CELLS=cells.main.json python3 experiments/harness/lane/watch.py deploy/pilot/run/lanes.main-2.json
```

prints, per lane, the service, the step, and for every cell of a pass under way: units ended, given up, run again, the last move and the unit it runs now; then the health of the database tool and of SRW, the free disk and memory; then `ALERTS` and `NOTES`. It reads only, and ends with 1 when there is an alert. The rules for an alert are at the top of [`watch.py`](../../experiments/harness/lane/watch.py).

**What a watcher may do, and nothing else:**

| What `watch.py` shows | What to do |
|---|---|
| No alert | Nothing. |
| A lane's service does not run and passes are left | Read why: the alert of a stopped cell says how its last crashed run ended (SRW's error text), and `journalctl --user -u lane-<name> -n 80` has the rest. If the tool and SRW answer as healthy and the backend of the lane answers, start the lane again with its `systemd-run` line and the plan in use, `deploy/pilot/run/lanes.main-2.json` (before that, `systemctl --user reset-failed lane-<name>`). At most twice per lane in one night: a lane that is started again while the cause is still there gives up one more unit in every cell and stops again (tried on test cells on 11 December 2026 with a model row that does not exist). |
| A lane's service ended with code 130 ("stopped as asked" in its log) and passes are left | A person stopped the lane. Do not start it again; whoever stopped it starts it. A lane is stopped like this when its backend is known not to answer (an account out of quota, a plan limit): started again while that lasts, every cell would give up one more unit. |
| A cell has stopped because a unit crashed twice, and its pass is still under way | Look at the unit's job in SRW's records (`run/lane/<run id>/srw/<job id>.*`). If the other cells of the lane keep ending units, the fault was the unit's: stop the lane gently, wait until its service has ended, start it again. The cell goes on behind the unit it gave up. If the other cells crash as well, the backend is down: let the lane end by itself (every cell stops after one unit) and start it again when the backend answers. |
| Units of several lanes end as "cancelled (driver: never started)" with no model call, while the other cells keep ending units | Neither the unit nor a backend: SRW created the job and never gave it to an agent. Such a job shows `workspace_creation` with `state: attention` and `reason_code: ssh_deadline` while it waits (SRW did not log into the new workspace within 30 seconds of its start, because SRW itself was too slow). Do not start a lane again for it; the misses go on until the cause is gone. A person looks at SRW: on 12 December the database pod `srw-postgres-0` stood at its memory limit (`kubectl -n srw top pod srw-postgres-0` against the limit in its spec) and read from the disk. Raising the limit is a change to SRW and needs the author's word. |
| A cell has stopped for another reason (no snapshot, a restore that could not be proved) | Leave the cell and its lane as they are. A person has to look at the graph before it goes on. |
| A cell has not moved for longer than a unit may take | Look at the job in SRW. Do not cancel it by hand; the driver's deadline does that. If the driver itself hangs, stop the lane gently and start it again. |
| The database tool or SRW does not answer as healthy | Wait and look again. The cells stop by themselves after one unit each. Do not restart the bundle while a lane runs. |
| Anything else | Leave it and write down what was seen. |

**Never while a run is under way:** `reset.sh`, `stop.sh`, `start.sh`, a change to a file of the checkouts, a `git` command that changes them, a write into a cell's graph, a change to SRW or to the model serving.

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
| SRW and k3s at the frozen versions | `helm -n srw history srw --max 1` shows revision 15, chart 0.6.1; `kubectl get node` shows `v1.36.7+k3s1`; SRW's run record of every job says `release_version` 0.6.1 |

## The settings

Where "status" says default, the value is what the code or the configuration holds today and nobody has decided it for the main run.

| Setting | Value | Where it is set | Status |
|---|---|---|---|
| Model, reasoning, temperature, top-p | DeepSeek-V4.1-Flash, reasoning level high, 0.2, 1.0, parallel tool calls on | `experiments/harness/job/construction.json` | decided (13 and 22 November) |
| SRW, the framework that runs the jobs | release 0.6.1 (source commit `b1c4d2c`), Helm revision 15, on k3s `v1.36.7+k3s1`; no upgrade of SRW or k3s, no change of SRW's values and no edit of the run models' catalog rows until the runs are done | the server | frozen (11 December) |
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
