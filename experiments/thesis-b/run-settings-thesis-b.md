# Settings of Thesis B's cells, in the harness's terms (6 Dec 2026)

What the driver needs to run a Thesis B configuration, named by the place where Thesis A's harness holds the value today (`experiments/harness/job/construction.json`, `deploy/pilot/cells.json`, `lane/drive.py`, the SRW catalog, `experiments/prompts/`). Source of the values: `agent-configs/A*.json` (frozen 21 Nov; A1 version 2 of 6 Dec). Everything not named here is A0's value and stays as the job file has it.

**The prompt texts are A0's for every configuration but A8 and A9.** Nothing new to write for A1, A2, A6; the template set `A-frozen-v1` with the hashes fixed after the acceptance pass.

## 1. The guaranteed cells (A1, A2, A6), property-graph arm, S1 to S4, three repetitions

| | A0 (his job file) | A1-v2 | A2-v1 | A6-v1 |
|---|---|---|---|---|
| `config_override.llm.model` (SRW catalog row) | `DeepSeek-V4.1-Flash` | **`gpt-6.2-sol`** (row to be added; OpenAI, Responses API, Thesis B's key in the catalog, never in a file) | **Qwen3.8-27B** (row to be added; served on Thesis A's GPUs, OpenAI-compatible; Hugging Face revision recorded) | `DeepSeek-V4.1-Flash` (same as A0) |
| `reasoning_level` | `high` | `high` | `high` | `high` |
| `temperature` / `top_p` | 0.2 / 1.0 | 0.2 / 1.0 requested; if the factories omit them for this row (as for `gpt-6.1-sol`), the model call records `not_exposed` | 0.2 / 1.0 | 0.2 / 1.0 |
| `parallel_tool_calls` | true | true (if the row allows; else false and recorded) | true (if vLLM's parser allows; else false and recorded) | true |
| `limits` 200 / 250 / 3, deadline 3,600 s, token stop 40 M | as A0 | as A0 | as A0 | as A0 |
| `cells.json` `mode` | `reject` | `reject` | `reject` | **`log_only`** (as `pilot-s4-pg-a6`) |
| prompt slot `max_self_corrections` (drive.py `fill()`, today 2) | 2 | 2 | 2 | 2 |
| prompt texts | A-frozen-v1 | same | same | same |
| expert, workspace image, network | as A0 | same | same | same |
| cell ids (draft `cells-thesis-b.draft.json`) | | `b-a1-s1-pg` … `b-a1-s4-pg`, ports 28201–28204 | `b-a2-s1-pg` … `b-a2-s4-pg`, 28205–28208 | `b-a6-s1-pg` … `b-a6-s4-pg`, 28209–28212 |

What this needs from the harness, beyond the catalog rows: the model settings are in the job file, one per pass. Either one job file per model (`construction-a1.json`, `construction-a2.json`; the hash of the file goes into `pass.json` and `jobs.jsonl` as today) or the cell carries a `model` override that the driver puts into `config_override.llm`. Thesis B has no preference; the record must show which model each job was sent with (SRW's run record does).

Job file `config_override.llm` for A1-v2, as the driver would send it:

```json
{"model": "gpt-6.2-sol", "reasoning_level": "high", "temperature": 0.2, "top_p": 1.0, "parallel_tool_calls": true}
```

For A2-v1 the same with the Qwen row's name. For A6 nothing changes in the job file; the cell's `mode` does the work.

## 2. The other configurations (best effort, after the guaranteed cells)

| | What differs from A0 | Where it is set |
|---|---|---|
| A3-v2 | model: `MiniMax-M4` (MiniMax API, OpenAI-compatible endpoint), Thesis B's key; reasoning effort `high` sent, the model reasons always | catalog row and a matrix block for the M4 family (the matrix has `minimax-m3`); job file `llm.model`; one smoke unit first |
| A4-v1 | `max_self_corrections` 0 | prompt slot in `drive.py fill()` (today a constant 2) → per cell; and the tool's correction cap once it enforces one |
| A5-v1 | `max_self_corrections` 1 | same |
| A7-v1 | no read tools | the MCP wrapper of the A7 cell refuses a statement that only reads (Thesis B's preference: the text and its hash stay A0's); or a binding without the read sentence |
| A8-v1 | few-shot template `A-fewshot-v1` | own template set in `experiments/prompts/` after the freeze of `A-frozen-v1`; examples from development units only; Thesis B writes it |
| A9-v1 | unit delivered in chunks | task part variant (`Chunk i of n` line); the driver splits the unit and runs the chunks under one `unit_open` |
| A10-v1 | budget 0.5 | job file: `limits` 100 / 125 / 3, token stop 20 M; deadline unchanged |

## 3. Not an option

Models of the drafting family (Claude Sonnet 5.5; agreement 1.0, 3.3) run no cell of either thesis, whatever the harness supports. Thesis A's anchors (GLM-5.3-Flash, Gemma 4 26B A4B) run no Thesis B cell either.
