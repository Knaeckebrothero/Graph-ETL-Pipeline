# Drafting the statements of the held-out units

The answer key of the benchmark lists what every held-out unit of the frozen sample says. A language model drafts these statements by the [codebook](../codebook.md), and the author checks every draft against its unit. This folder holds the program that makes the drafts and the program that checks them formally.

The units of [`experiments/sample/frozen/blind_subset.csv`](../../experiments/sample/frozen/blind_subset.csv) are never drafted here. The author codes them by hand before any draft of them exists.

## The files

| File | What it is |
|---|---|
| `draft_statements.py` | builds the instruction, plans, runs a trial, runs the drafting, reports what is stored |
| `reply_form.md` | the fixed form of a reply; it is the last part of the instruction |
| `trial_units.csv` | thirteen units outside the sample for a trial, drawn by a fixed rule |
| `check_drafts.py` | checks stored drafts by program and lists what fails |
| `test_guard.py` | tests that need no network and no key |

## The order of the steps

All commands are run from the root of the repository, with the Python environment of the repository.

1. **Test.** `python benchmark/drafting/test_guard.py` proves the guard, the cut of the instruction, the form of a request, the second attempt and the stop at the spending cap, with a stand-in for the provider.
2. **Plan.** `python benchmark/drafting/draft_statements.py plan --model MODEL` counts the units per kind of source, checks every unit file against the hash of the manifest and estimates tokens and cost from sizes. It sends nothing.
3. **Trial.** `python benchmark/drafting/draft_statements.py trial --model MODEL --effort EFFORT --out trial-01` drafts the units of `trial_units.csv`. A trial takes units of the bucket `unselected` only.
4. **Check the trial.** `python benchmark/drafting/check_drafts.py trial-01`, then `plan --model MODEL --measured trial-01` to scale the measured output to the run.
5. **Run.** `python benchmark/drafting/draft_statements.py run --model MODEL --effort EFFORT --out run-01 --max-usd SUM` drafts the 384 units. The same command takes a stopped run up again: what is stored is not requested a second time.
6. **Check the run.** `python benchmark/drafting/check_drafts.py run-01`.

`status --out NAME` reports at any time what a trial or run has stored and what it cost, without a request.

## The guard

- The list of the run is built from `frozen/manifest.csv` (bucket `held-out`) minus `frozen/blind_subset.csv`.
- The program stops before any request if the list is not exactly 384 units, if a unit of the blind subset is in it, if the blind subset names another manifest, or if a unit file does not have the hash the manifest records.
- A unit of the blind subset that is named by hand (`--only`) is refused. No file of such a unit is opened.

## The instruction and the request

- The instruction is cut by the program from `benchmark/codebook.md`: sections 2 to 4 and both annexes, which the codebook's own table of readers names as the drafting model's instructions. A short opening stands before them and `reply_form.md` after them. `draft_statements.py instruction` prints the text and its hash.
- One request per unit: the instruction as the system text, then the unit exactly as the run agents get it, and nothing else.
- The model and the effort are given on the command line and have no default. The models in question accept no sampling value, so none is sent; their thinking is adaptive and its depth follows the effort.
- The three tags that are set by hand, the tick "says which rule applies" and the two flags are not drafted.
- An anchor in running text is the passage itself. For a row of a table the model copies the opening of the row up to the cell that names the item, the code or the place; the check finds the row by it.

## Batches, caching and the spending cap

- By default the requests go in batches, which cost half. The first batch is small (16 units) and measures the cost; the following ones hold 48 units. `--one-by-one` sends one call at a time.
- The provider is asked to keep the instruction in its cache. Before each batch one request that asks for no output fills the cache, so that the requests of the batch can read it. `--no-prewarm`, `--cache-ttl` and `--no-cache` change this.
- `--max-usd` is required for a run. Before every batch the program adds up what the stored usage has cost at the prices of the run and what the next batch may cost (1.3 times the measured cost per byte of unit text; before anything is measured, a high estimate). If the sum passes the cap, no further request is sent.
- The prices in the program are list prices in US dollars per million tokens, read on 20 December 2026. `--price-in`, `--price-out` and `--price-cache-read` replace them.

## What is stored

Under `benchmark/drafts/NAME/`:

| File | Content |
|---|---|
| `run.json` | model, effort, cap on tokens, hashes of instruction, codebook, reply form and manifest, prices, state of the repository |
| `instruction.txt` | the instruction as it was sent |
| `units/UNIT.json` | the first attempt of a unit: the reply as it came, the hashes of unit and instruction, the settings of the request, the model id the provider returned, the usage, the stop reason, the batch |
| `units/UNIT.attempt2.json` | the second attempt, where the first failed, was refused, was cut off or did not hold the reply form |
| `state.json`, `log.jsonl` | the batches and what happened when |
| `files.sha256` | every stored file with its hash, written when the command ends |
| `checks/` | written by `check_drafts.py`: `findings.csv` and `summary.json` |

A stored reply is never written again and never repaired. A unit gets at most two attempts; a reply that was cut off gets twice the cap on tokens in its second attempt. No other model steps in.

## The checks

`check_drafts.py` reads the last attempt of every unit and lists, per drafted line:

- an anchor that does not stand word for word in the unit (runs of blanks and line breaks count as one blank);
- a value that is not on its list (scope, modality, kind, second kind);
- an empty slot the codebook requires, and further slots on a statement outside the population.

It changes nothing in the stored files and repairs nothing.

## What is needed

- The package `anthropic` in a release that knows `output_config` (0.84.0 does, 0.76.0 does not). The program says so if the installed release is too old.
- The key in the environment variable `ANTHROPIC_API_KEY` of the shell that runs the command. The program reads it from nowhere else, does not print it and stores it nowhere.
- For a key that works in several workspaces of its organization: the id of the workspace in the environment variable `ANTHROPIC_WORKSPACE_ID`. The provider rejects every request of such a key that names no workspace. The id is sent as the header `anthropic-workspace-id` and is stored nowhere. A key that belongs to one workspace needs none.
- The unit files under `experiments/sample/out/units/`, as `cut_units.py` writes them.

## Not yet tried against the provider

The program was written and tested without a key. A trial shows whether these hold:

- that the provider accepts the settings as sent (adaptive thinking, the effort, the cap on tokens, the caching of the system text with a lifetime of one hour) for the chosen model, in a batch as well;
- that the request without output fills the cache and that the requests of a batch read it;
- how many tokens the model thinks and writes per unit, which decides the cost;
- that the replies keep the reply form.
