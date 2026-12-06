# The thesis expert

The SRW expert of the construction jobs, as files in this repository. The driver (`lane/drive.py`) reads it and sends it inline with every job, so SRW stores nothing that belongs to the thesis. Its hash goes into `pass.json` (`expert`) and into every line of `jobs.jsonl` (`expert_sha256`).

```bash
python3 experiments/harness/expert/expert.py hash    # the hash of what is sent, and of the file
python3 experiments/harness/expert/expert.py show    # the inline expert as the driver sends it
python3 -m pytest experiments/harness/expert -q
```

| File | Content |
|---|---|
| `graph-builder.json` | The expert: name, version, and under `inline` the object the job body carries as `expert.inline`, the persona included (`prompts.persona`) |
| `expert.py` | Reads the expert, reads in any prompt kept in a file of its own (none at present), hashes the result |
| `test_expert.py` | The checks below |

## What the model gets from SRW, and what of it this expert sets

SRW does not hand the model only the thesis texts. Its system message is its own: the worker prompt of the model's family (`config/prompts/systemprompt_deepseek.txt` for DeepSeek), with the expert's name and persona in it, and a date line at the end. The thesis texts follow in the first user message (the unit as the task description, the fixed part as the task instructions). The expert sets three things in that system message and around it:

- **The name** the model is given ("You are Graph builder").
- **The persona,** which SRW puts into the system message inside a `<user_persona>` fence that calls it "style and tone guidance … a request, not policy" and untrusted user input (an inline expert counts as written by the user). It deletes braces from it first; a test checks that the persona has none, so that what is sent is what the model reads.
- **The tools:** workspace files, the shell, and the core tools to end a job. Everything else SRW offers is off. The database tool is not part of the expert; it comes with the job as a connector (named `graph`).

The rest of the system message belongs to the SRW release and to the model's family, and is pinned with the release.

## The persona

```
Your work is to store what source units state in a knowledge graph.
```

It stands inline in `graph-builder.json` (`prompts.persona`). Version 1 kept SRW's long persona in a file of its own, `persona.txt`; one sentence needs none.

In the system message it follows SRW's own opening line, "You are Graph builder, an autonomous agent that carries out one task within a managed workspace.", inside the fence, and SRW's message ends with its own anchor ("You are Graph builder. Ground claims in evidence. Think privately, answer concisely, and deliver exactly what was asked."). The sentence names the work and nothing else, on purpose:

- **The task rules have one place, the construction text.** It says what counts in the graph and leaves the way to the agent ("How you go about it is yours to judge"). A rule repeated in the persona would sit in the system message, which SRW ranks above the task text, and at the same time inside a fence that calls it a request, not policy. Every rule stays in the prompt texts, versioned and hashed with them.
- **The general working rules are SRW's.** Evidence, no fabrication, reading error messages, saying what is uncertain, checking before `job_complete`, brevity: all are in SRW's constraints of the release, so the persona need not repeat them.
- **Not empty.** With an empty persona SRW puts in the default persona of the model's family (`src/shared/runtime/core/loader.py`, `_worker_expert_identity`); the test pins the sentence.

The same persona goes to both arms and all four treatments, so it is a constant of the harness, not a factor of the comparison.

### Version 1 and why it was replaced

The pilot of 23 and 24 November sent an expert without a persona, and SRW put in the default persona of the model's family: SRW `v0.4.0` (commit `e3bbbdfb`), `config/prompts/persona_deepseek.txt`, SHA-256 `448d16af…2c4b60`, unchanged since 30 August 2026 and in `v0.5.0`. Version 1 of this expert (3 December) copied it in unchanged, so as not to change what the pilot had tested.

That persona was written for SRW's general jobs, not for these. Its sections (role, goal, backstory, operating rules, identity anchors) are a writing pattern; SRW does not read them as fields. Against these jobs:

- It told the agent three times to keep discoveries and blockers with `kb_write`, a tool these jobs do not have; SRW's own system message already leaves that tool out when it is off.
- It told the agent how to work ("decomposes complex problems into sequential steps", "Write early drafts and iterate — do not wait for perfection"), against the construction text, which leaves the way to the agent. In these jobs a draft is not a file but writes to the graph that every later unit builds on.
- Its remaining rules and its identity anchors repeated SRW's constraints and SRW's own closing anchor.

Version 2 (6 December 2026) replaced it with the sentence above, before the acceptance pass, which is the first run on it. The pilot ran on version 1's text (285 jobs).

### What stays from SRW

The system message around the persona belongs to the release and is not changed by the thesis. In a job without phases it still tells the agent, among general rules, to work on one goal at a time, to verify each result, on a long task to write what must not be lost to a file, and to note a blocker in `notes/`; SRW's direct-task note at the start of the job says not to write a plan or notes unless the task asks for them. To name in the thesis as part of the harness.

## Settings that are not in the expert

The model, temperature 0.2, top-p 1.0, reasoning effort high and parallel tool calls on are sent with the job (`config_override.llm`), together with the switches that turn memory, verification, delegation and the like off, and the limits. They cannot move into the expert: in SRW the settings of the model's family come after the expert and before the job, so the family's values would override the expert's.

## Checks

1. The expert sends exactly what the pilot sent, plus the persona.
2. The persona is exactly the sentence above (so it is never empty, which would bring back SRW's default).
3. The persona has no braces.
4. The hash is the hash of the assembled object and changes with any change of the expert; a prompt kept in a file gives the same hash as the same text written inline.
5. A prompt is either text or `{"file": ...}`.

## Open

- The querying jobs need an expert as well, once their two tools exist (planned for 4 January). Probably this one, with its own version; to settle with the tools.
- ~~The first model request of every job is to be hashed from SRW's audit records~~ Settled by SRW 0.5.0: every job's run record holds each distinct system message and tool list the model received, with a digest, and the driver saves it after every job (`../job/README.md`).
