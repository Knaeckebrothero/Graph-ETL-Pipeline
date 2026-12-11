# Settings of Thesis B's cells, in the harness's terms (6 Dec 2026, revised 11 Dec)

What the driver needs to run a Thesis B configuration, named by the place where Thesis A's harness holds the value today (`experiments/harness/job/construction.json`, `deploy/pilot/cells.json`, `lane/drive.py`, the SRW catalog, `experiments/prompts/`). Source of the values: `agent-configs/A*.json` (frozen 21 Nov; A1 and A3 version 2 of 6 Dec). Everything not named here is A0's value and stays as the job file has it.

**10 Dec:** the driver takes another job file per pass (`drive.py --job`, harness-db-tool 9de985f). Thesis B's job files are in `job/`: `construction-a1.json` (gpt-6.2-sol; the same hash as Thesis A's `test-gpt-6.2-sol.json` of 8 Dec, 0f8d9eb6…), `construction-a2.json` (Qwen row), `construction-a3.json` (MiniMax-M4). Each is `construction.json` with only `config_override.llm` changed. The cells draft names the file per cell (`job`).

**The prompt texts are A0's for every configuration but A8 and A9.** Nothing new to write for A1, A2, A6; the template set `A-frozen-v1` with the hashes fixed after the acceptance pass.

## 1. The guaranteed cells (A1, A2, A6), property-graph arm, S1 to S4, three repetitions

| | A0 (his job file) | A1-v2 | A2-v1 | A6-v1 |
|---|---|---|---|---|
| `config_override.llm.model` (SRW catalog row) | `DeepSeek-V4.1-Flash` | **`gpt-6.2-sol`** (row exists: Thesis A's timing pass of 8 Dec, 108 units, 0 crashes; through SRW's subscription proxy there, which key the main run uses is open) | **Qwen3.8-27B** (row to be added; served on Thesis A's GPUs, OpenAI-compatible; Hugging Face revision recorded) | `DeepSeek-V4.1-Flash` (same as A0) |
| `reasoning_level` | `high` | `high` | **`xhigh`**: SRW 0.6.0's family block `qwen3.8-27b` knows `low`, `medium`, `xhigh` only (default `xhigh`); the config's `high` maps to the family's highest level and the model call records the level sent (D13) | `high` |
| `temperature` / `top_p` | 0.2 / 1.0 | **not sent**: the model refuses both, SRW omits them for the family (confirmed 8 Dec); the config's 0.2 / 1.0 are recorded as `not_exposed` (D11) | 0.2 / 1.0 | 0.2 / 1.0 |
| `parallel_tool_calls` | true | true (several tool calls per reply, confirmed 8 Dec) | true (if vLLM's parser allows; else false and recorded) | true |
| job file (`drive.py --job`) | `construction.json` | `job/construction-a1.json` | `job/construction-a2.json` | `construction.json` |
| `limits` 200 / 250 / 3, deadline 3,600 s, token stop 40 M | as A0 | as A0 | as A0 | as A0 |
| context window (SRW catalog row `context_window`, else the family block's `model_max_context_tokens`; compaction at 80 %; not a job setting) | **400,000** (catalog row; the block says 1 M) | 400,000 (catalog row; the block `gpt-6.2` says 1.05 M) | **open**: the block `qwen3.8-27b` says 262,144; the row should say 400,000 if Thesis A's vLLM serves that length (`max_model_len`), else 262,144 and D15 says so | 400,000 (as A0) |
| `cells.json` `mode` | `reject` | `reject` | `reject` | **`log_only`** (as `pilot-s4-pg-a6`) |
| prompt slot `max_self_corrections` (drive.py `fill()`, today 2) | 2 | 2 | 2 | 2 |
| prompt texts | A-frozen-v1 | same | same | same |
| expert, workspace image, network | as A0 | same | same | same |
| cell ids (draft `cells-thesis-b.draft.json`) | | `b-a1-s1-pg` … `b-a1-s4-pg`, ports 28201–28204 | `b-a2-s1-pg` … `b-a2-s4-pg`, 28205–28208 | `b-a6-s1-pg` … `b-a6-s4-pg`, 28209–28212 |

**Context window (11 Dec).** No configuration of Thesis B names one, and the job file has no key for it: SRW takes the catalog row's `context_window`, else the family block, and compacts the conversation at 80 % of it (`CONTEXT_THRESHOLD_FRACTION`, `loader.py`). The run records of 6 and 8 Dec show `context_threshold_tokens` 320,000 for `DeepSeek-V4.1-Flash` and `gpt-6.2-sol` (so a window of 400,000 set in the catalog rows; the blocks say 1 M and 1.05 M) and 104,857 for `gemma-4-moe` (the block's 131,072). No call of those passes reached a threshold: the largest prompt was 247,937 tokens (DeepSeek, one job, 15 calls above 209,715), 56,963 for GPT, 71,386 for Gemma; the medians 29,083 / 12,623 / 18,281. Under the Qwen block's 262,144 the threshold would be 209,715, and that one DeepSeek job would have compacted. So that compaction stays no difference between the cells, the rows for `Qwen3.8-27B` and `MiniMax-M4` should carry the same 400,000 as A0's (asked of Thesis A on 11 Dec); for Qwen this needs the served length to allow it. Whatever is set is read back from the run record, not from a file of Thesis B.

The model settings are in the job file, one per pass: since 8 Dec the driver takes it with `--job` and records it in `pass.json` (`job`) and `jobs.jsonl` (`job_sha256`); `--resume` takes the same file again. A pass of A1 cells therefore runs with `--job experiments/thesis-b/job/construction-a1.json`, one of A2 cells with `construction-a2.json`. The run record shows which model each job was sent with.

Job file `config_override.llm` for A1-v2, as the driver sends it (identical to Thesis A's `test-gpt-6.2-sol.json`):

```json
{"model": "gpt-6.2-sol", "reasoning_level": "high", "parallel_tool_calls": true}
```

For A2-v1 `{"model": "Qwen3.8-27B", "reasoning_level": "high", "temperature": 0.2, "top_p": 1.0, "parallel_tool_calls": true}` with the row's final name. For A6 nothing changes in the job file; the cell's `mode` does the work.

## 2. The other configurations (best effort, after the guaranteed cells)

| | What differs from A0 | Where it is set |
|---|---|---|
| A3-v2 | model: `MiniMax-M4` (MiniMax API, OpenAI-compatible endpoint), Thesis B's key; reasoning effort `high` sent, the model reasons always. **SRW 0.6.0 has the family block `minimax-m4`** (effort low to max, default max; temperature 1.0 and top-p 0.95 fixed by the API, so the config's 0.2 / 1.0 are not sendable and are recorded as `not_exposed`, as for A1; several tool calls per reply are the model's default) | catalog row only (no family block needed), with `context_window` 400,000 as A0's row (the block says 1 M); `job/construction-a3.json` sends model, `reasoning_level: high`, `parallel_tool_calls`; cells `b-a3-s1-pg` to `b-a3-s4-pg` (ports 28213 to 28216) in the draft, `enabled: false` until the row exists and one smoke unit passed |
| A4-v1 | `max_self_corrections` 0 | prompt slot in `drive.py fill()` (today a constant 2) → per cell; and the tool's correction cap once it enforces one |
| A5-v1 | `max_self_corrections` 1 | same |
| A7-v1 | no read tools | the MCP wrapper of the A7 cell refuses a statement that only reads (Thesis B's preference: the text and its hash stay A0's); or a binding without the read sentence |
| A8-v1 | few-shot template `A-fewshot-v1` | own template set in `experiments/prompts/` after the freeze of `A-frozen-v1`; examples from development units only; Thesis B writes it |
| A9-v1 | unit delivered in chunks | task part variant (`Chunk i of n` line); the driver splits the unit and runs the chunks under one `unit_open` |
| A10-v1 | budget 0.5 | job file: `limits` 100 / 125 / 3, token stop 20 M; deadline unchanged |

## 3. Not an option

Models of the drafting family (Claude Sonnet 5.5; agreement 1.0, 3.3) run no cell of either thesis, whatever the harness supports. Thesis A's anchors (GLM-5.3-Flash, Gemma 4 26B A4B) run no Thesis B cell either.
