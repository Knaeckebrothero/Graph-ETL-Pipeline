#!/usr/bin/env python3
"""Run one pass: a list of units through a list of cells, one SRW job per unit.

    python3 drive.py --label s4dev --cells pilot-s4-pg --units dev5
    python3 drive.py --label pg --cells pilot-s4-pg pilot-s3-pg pilot-s1-pg --units pilot
    python3 drive.py --label all6 --cells all --units pilot
    PILOT_CELLS=cells.main.json python3 drive.py --label a0-r1 --cells <the cells of round 1> --units main

Inside a cell the units run one after another, in the given order, each as its own job with a fresh
context: the unit is opened at the database tool before the job and closed after the job has ended,
however it ended. Different cells run side by side (one thread per cell).

Per unit: fill the two prompt texts for the cell's arm and schema, open the unit, create the job, wait
until it has ended, close the unit, export SRW's records of the job. At the start and the end of the
pass: the station's stack id. Writes deploy/pilot/run/lane/<run id>/ (pass.json, jobs.jsonl,
prompts/, srw/).

When a unit closes, the database tool writes the cell's graph out and hashes it (its snapshot folder has
to be set). A unit that crashed is run once more from the snapshot before it; one that crashed twice is
given up and the graph set back; what counts as a crash is in cell_loop.py. With --stop-on-error a cell
stops after a unit it gave up, so that a backend that is down costs each cell one unit and not all of them.
The driver ends with 2 when a cell did not come to the end of its units (pass.json: units_left), with 0
only when every unit of every cell is done or given up. A pass that was interrupted or is not through
goes on with

    python3 drive.py --resume pilot-all6-20261124T001436Z

which takes cells, units and limits from the pass's own pass.json, stops jobs the interrupted pass left
running, sets every cell's graph back to its last snapshot if it has moved on, and skips the units that
are done.

To stop a pass: Ctrl-C once (for a service, `systemctl --user stop --no-block drive-<name>`, which sends
the same signal). No cell starts another unit, the units under way run to their end and are closed and
recorded as usual, and the driver ends when the last one has. A second Ctrl-C ends the driver at once,
leaving jobs running and units open; --resume deals with both. Until 8 December 2026 a Ctrl-C ended
nothing: the cells went on starting units (found in the test pass on SRW 0.6.0). State of 28 November 2026: the snapshot, the restore and the rule are tested (dbtool/tests,
test_cell_loop.py); no pass has run with them through SRW yet.

Carried over from the proof of concept's drive_poc.py and poc_variants.py (variant `agent`: a job
without phases), made to work for several cells. Reads deploy/pilot/run/srw.env (one token per cell),
keys.env, setup/<cell>.json (written by setup_cells.py).
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import sys
import threading
import time
import traceback
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import common  # noqa: E402
from cell_loop import CellStopped, jobs_left_running, run_units, state_of, units_left  # noqa: E402
from common import (DEV5, OUT, PROMPTS_DIR, SCHEMAS, SrwClient, cell_of, development_unit, export, main_units, now,  # noqa: E402
                    pilot_units, setup_of, stack_id, token_of_cell, tokens_so_far, tool_control, tool_health,
                    tool_restore, tool_snapshot)

sys.path.insert(0, str(PROMPTS_DIR))
import prompts  # noqa: E402  (the thesis repository's own filler; read, never changed)

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "expert"))
import expert  # noqa: E402  (the thesis expert: experiments/harness/expert/)
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "job"))
import job as jobdef  # noqa: E402  (the thesis job: experiments/harness/job/)

TERMINAL = {"completed", "failed", "cancelled"}
PARKED = {"pending_review", "waiting_for_reply", "reviewing", "waiting", "paused"}
# SRW has no token limit: the driver stops a job above --max-tokens (input plus output, summed from SRW's model-call
# records while the job runs) and reports one above --token-report (decided 23 and 24 November 2026).

# The expert of every construction job, read once: identity, tools and persona (README in experiments/harness/expert/).
EXPERT, EXPERT_RECORD = expert.load()
# The job of every construction unit, read once: what SRW receives and the driver's own limits
# (README in experiments/harness/job/). Model, settings, switches, limits and network are in that file.
JOB, JOB_RECORD = jobdef.load()


def use_job(path: Path) -> None:
    """Another job file of experiments/harness/job/: a different model or setting is a different file."""
    global JOB, JOB_RECORD
    JOB, JOB_RECORD = jobdef.load(path)


LOCK = threading.Lock()
STOP = threading.Event()   # set by the first Ctrl-C: no cell starts another unit


def llm(args=None) -> dict:
    """The model settings every job sends (from the job file). They stay on the job: in SRW the settings of
    the model's family come after the expert and before the job, so in the expert they would be overridden."""
    return dict(JOB["body"]["config_override"]["llm"])


def limits(args=None) -> dict:
    """SRW's limits per job (from the job file)."""
    return dict(JOB["body"]["config_override"]["limits"])


def job_body(*, cell: dict, setup: dict, unit: dict, run_id: str, index: int, texts: dict, args, number: int = 1) -> dict:
    """The SRW job of one unit: experiments/harness/job/construction.json with its slots filled. The fixed
    part of the prompt is the job's instructions, the task part its description; the expert comes from
    experiments/harness/expert/ and is sent inline, persona included. SRW stores no thesis expert,
    prompt or tool."""
    return jobdef.fill(JOB["body"], {
        "project_id": setup["project_id"],
        "graph_connector_id": setup["mcp_id"],
        "run_query_connector_id": setup["env_id"],
        "experiment": {"run_id": run_id, "cell_id": cell["id"], "unit_id": unit["unit_id"], "unit_index": index,
                       "attempt": number, "label": args.label},
        "unit_text": texts["user"],
        "fixed_text": texts["system"],
        "expert": EXPERT,
    })


def fill(cell: dict, unit_id: str, out: Path) -> dict[str, str]:
    values = {
        "schema_description": (SCHEMAS / cell["realisation"] / "description.construction.txt").read_text(encoding="utf-8"),
        "max_self_corrections": 2,
        "max_rows_shown": 200,
        "unit": (common.UNITS_DIR / f"{unit_id}.txt").read_text(encoding="utf-8"),
    }
    texts = prompts.assemble("construction", cell["arm"], values)
    out.mkdir(parents=True, exist_ok=True)
    for part, text in texts.items():
        (out / f"construction.{cell['arm']}.{part}.txt").write_text(text, encoding="utf-8")
    return texts


def stop_job(client: SrwClient, job_id: str) -> tuple[dict, str]:
    """Cancel a job and wait until it has really stopped (the unit stays open until then)."""
    client.call("PUT", f"/jobs/{job_id}/cancel")
    job, status = {}, "unknown"
    for _ in range(60):
        time.sleep(5)
        code, answer = client.call("GET", f"/jobs/{job_id}")
        if code == 200:
            job, status = answer, answer.get("status")
            if status in TERMINAL:
                break
    return job, status


START_TIMEOUT = 1200   # s in "created": the acceptance pass of 6 December saw starts up to 816 s under load,
                       # and jobs that never started (SRW missed its 30 s window to publish the workspace)


def wait_job(client: SrwClient, job_id: str, args, summary: dict, log) -> dict:
    started, last, job, status = time.monotonic(), None, {}, "unknown"
    last_token_check = time.monotonic()
    while True:
        time.sleep(5)
        code, answer = client.call("GET", f"/jobs/{job_id}")
        if code == 200:
            job, status = answer, answer.get("status")
        else:
            status = f"http {code}"
        if status != last:
            log(f"{int(time.monotonic() - started):5d} s  {status}")
            last = status
        if status in TERMINAL or status in PARKED:
            break
        if args.max_tokens and time.monotonic() - last_token_check >= args.token_check_seconds:
            last_token_check = time.monotonic()
            try:
                used = tokens_so_far(job_id)
            except Exception as error:               # a failed count must not stop the job; try again later
                used = None
                log(f"token count failed: {error}")
            if used is not None and used > args.max_tokens:
                summary.update(ended_by="driver: token limit", stopped_at="token_limit", tokens_at_stop=used)
                log(f"token limit: {used:,} tokens > {args.max_tokens:,}; stopping the job")
                stopped, stopped_status = stop_job(client, job_id)
                job, status = stopped or job, stopped_status
                break
        never_started = status == "created" and time.monotonic() - started > START_TIMEOUT
        if never_started or time.monotonic() - started > args.deadline:
            summary.update(ended_by="driver: never started" if never_started else "driver: deadline",
                           stopped_at="start_timeout" if never_started else "deadline")
            client.call("PUT", f"/jobs/{job_id}/cancel")
            # the unit stays open until the job has really stopped
            for _ in range(60):
                time.sleep(5)
                code, answer = client.call("GET", f"/jobs/{job_id}")
                if code == 200 and answer.get("status") in TERMINAL:
                    job, status = answer, answer.get("status")
                    break
            break
    freeze = job.get("freeze_data")
    if isinstance(freeze, str):                       # SRW answers with the freeze record as a JSON string
        try:
            freeze = json.loads(freeze)
        except ValueError:
            freeze = {}
    freeze = freeze if isinstance(freeze, dict) else {}
    summary.update(status=status, wall_seconds=round(time.monotonic() - started, 1), ended_at=now(),
                   error_message=job.get("error_message"), freeze_type=freeze.get("freeze_type"),
                   freeze_reason=freeze.get("reason"))
    message = job.get("error_message") or ""
    if freeze.get("freeze_type") == "budget_exceeded":
        summary.setdefault("stopped_at", "tool_call_limit")
    elif "max_llm_calls_per_job" in message:
        summary.setdefault("stopped_at", "model_call_limit")
    elif "max_plain_replies_in_a_row" in message:
        summary.setdefault("stopped_at", "plain_reply_limit")
    if status in PARKED:
        # SRW stopped the job and waits for a person, or parked it (outcome unknown): the unit is not done
        summary.setdefault("ended_by", f"srw: parked as {status}")
        code, _ = client.call("PUT", f"/jobs/{job_id}/cancel")
        summary["cancel_after_park_http"] = code
        for _ in range(60):
            time.sleep(5)
            code, answer = client.call("GET", f"/jobs/{job_id}")
            if code == 200 and answer.get("status") in TERMINAL:
                break
    else:
        summary.setdefault("ended_by", f"srw: {status}")
    return job


def run_record_digest(body: bytes) -> tuple[str, bool]:
    """The digest SRW gives a run record, and whether the bytes match it: SHA-256 over the bytes between
    `"record":` and the last `,"texts":` (SRW docs/reproducing-a-job.md)."""
    digest = json.loads(body)["digest"]
    record = body[body.index(b'"record":') + 9: body.rindex(b',"texts":')]
    return digest, "sha256:" + hashlib.sha256(record).hexdigest() == digest


def save_run_record(client: SrwClient, job_id: str, target: Path) -> dict:
    """SRW's run record of the job (its configuration as asked for and as resolved, the software and
    connectors of every start, the system messages and tool lists the model received), saved byte for byte
    as <job>.run-record.json, its digest checked."""
    request = urllib.request.Request(f"{client.api}/jobs/{job_id}/run-record",
                                     headers={"Authorization": f"Bearer {client.token}"})
    with urllib.request.urlopen(request, timeout=120, context=common.UNSAFE if client.api.startswith("https") else None) as response:
        body = response.read()
    (target / f"{job_id}.run-record.json").write_bytes(body)
    digest, intact = run_record_digest(body)
    return {"digest": digest, "intact": intact, "bytes": len(body)}


def moment(value) -> datetime.datetime:
    return datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def jobs_with_marker(client: SrwClient, body: dict, since: str) -> list[dict]:
    """The project's jobs created since `since` that carry this run's marker (context.experiment), newest
    first. SRW creates no job twice on its own, but it has no key against a request sent twice: when the
    answer to creating a job is lost (on 6 December 2026 a POST timed out while SRW was stalled, and SRW
    had created the job all the same), the job exists without the driver knowing it."""
    code, page = client.call("GET", f"/jobs?project_id={body['project_id']}&limit=100")
    if code != 200:
        return []
    found = []
    for job in page.get("jobs") or []:
        if moment(job.get("created_at")) < moment(since) - datetime.timedelta(seconds=5):
            continue
        code, full = client.call("GET", f"/jobs/{job['id']}")
        context = full.get("context") if code == 200 else None
        context = json.loads(context) if isinstance(context, str) else (context or {})
        if context.get("experiment") == body["context"]["experiment"]:
            found.append(full)
    return found


def run_unit(cell: dict, setup: dict, unit: dict, index: int, run_id: str, pass_dir: Path, args, log,
             number: int = 1, note=None) -> dict:
    """One run of one unit. `number` is 2 for a unit that crashed and is run again."""
    client = SrwClient(token_of_cell(cell["id"]))
    texts = fill(cell, unit["unit_id"], pass_dir / "prompts" / cell["id"] / unit["unit_id"])
    body = job_body(cell=cell, setup=setup, unit=unit, run_id=run_id, index=index, texts=texts, args=args, number=number)
    summary = {"run_id": run_id, "label": args.label, "cell": cell["id"], "unit_id": unit["unit_id"], "unit_index": index,
               "attempt": number, "limits": limits(args), "llm": llm(args), "expert_sha256": EXPERT_RECORD["sha256"],
               "job_sha256": JOB_RECORD["sha256"]}
    tool_control(cell["id"], "POST", {"unit_id": unit["unit_id"], "run_id": run_id, "source_id": unit["source_id"],
                                      "stratum": unit["stratum"], "attempt": number})
    opened, job_id, job = now(), None, {}
    failed_posts = 0
    try:
        failed_posts = 0
        for attempt in range(6):                      # SRW's API may be restarting: try again for a minute
            code, created = client.call("POST", "/jobs", body)
            if code in (200, 201) or code < 500:
                break
            failed_posts += 1
            time.sleep(10)
            found = jobs_with_marker(client, body, opened)   # the answer may be lost although the job exists
            if found:
                code, created = 200, found[0]
                summary["adopted_after_lost_answer"] = True
                log(f"the answer to creating the job was lost; SRW had created {found[0]['id']}: taken over")
                break
        if code not in (200, 201):
            summary.update(status="not_created", http=code, answer=created)
            log(f"not created: {code} {json.dumps(created)[:600]}")
            return summary
        job_id = created["id"]
        summary.update(job_id=job_id, created_at=now())
        log(f"job {job_id} created")
        if note:                                      # so that a pass that goes on later can stop a job left running
            note({"event": "job_created", "cell": cell["id"], "unit_id": unit["unit_id"], "attempt": number,
                  "job_id": job_id, "ts": now()})
        job = wait_job(client, job_id, args, summary, log)
    finally:
        if job_id and failed_posts:                  # a duplicate created behind a lost answer must not run on
            for other in jobs_with_marker(client, body, opened):
                if other["id"] != job_id:
                    log(f"cancelling {other['id']}: a second job of this unit, from a lost answer")
                    stop_job(client, other["id"])
                    summary.setdefault("duplicates_cancelled", []).append(other["id"])
        try:
            closed = tool_control(cell["id"], "DELETE")
            summary.update(snapshot=closed.get("snapshot"), tool_fault=closed.get("fault"))
        except Exception as error:
            summary["close_error"] = str(error)
        summary.update(unit_opened_at=opened, unit_closed_at=now())
    time.sleep(8)                                     # the last audit rows are written after the end
    try:
        summary["records"] = export(job_id, opened, pass_dir / "srw")
    except Exception as error:                        # a failed export must not hide how the unit ended
        summary["records_error"] = f"{type(error).__name__}: {error}"
    try:
        summary["run_record"] = save_run_record(client, job_id, pass_dir / "srw")
    except Exception as error:                        # a missing run record must not hide how the unit ended
        summary["run_record_error"] = f"{type(error).__name__}: {error}"
    (pass_dir / "srw" / f"{job_id}.job.json").write_text(json.dumps(job, ensure_ascii=False, indent=1, default=str), encoding="utf-8")
    tokens = (summary.get("records") or {}).get("tokens") or {}
    summary["over_token_report"] = (tokens.get("input") or 0) + (tokens.get("output") or 0) > args.token_report
    return summary


def run_cell(cell_id: str, units: list[dict], run_id: str, pass_dir: Path, args, results: dict,
             earlier: list[dict] | None = None) -> None:
    """The units of one cell, by the rule of cell_loop.py. `earlier` is the list of jobs of the interrupted pass
    this one goes on from."""
    cell, setup = cell_of(cell_id), setup_of(cell_id)

    def note(entry: dict) -> None:
        entry.setdefault("cell", cell_id)
        with LOCK:
            with (pass_dir / "jobs.jsonl").open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if entry.get("event") is None:
            results.setdefault(cell_id, []).append(entry)

    def say(text: str, where: str = "") -> None:
        with LOCK:
            print(f"{datetime.datetime.now():%H:%M:%S} {cell_id} {where} {text}", flush=True)

    def attempt(unit: dict, index: int, number: int) -> dict:
        where = f"[{index}/{len(units)}] {unit['unit_id']}" + (" (run again)" if number > 1 else "")
        log = lambda text: say(text, where)
        log("start")
        try:
            summary = run_unit(cell, setup, unit, index, run_id, pass_dir, args, log, number, note)
        except Exception as error:
            summary = {"run_id": run_id, "cell": cell_id, "unit_id": unit["unit_id"], "unit_index": index,
                       "status": "driver_error", "error": f"{type(error).__name__}: {error}", "trace": traceback.format_exc()[-2000:]}
            try:                                      # the unit must not stay open; what it left is in the snapshot's place
                closed = tool_control(cell_id, "DELETE")
                summary.update(snapshot=closed.get("snapshot"), tool_fault=closed.get("fault"))
            except Exception as close_error:
                summary["close_error"] = str(close_error)
        records = summary.get("records") or {}
        log(f"ended: {summary.get('status')} ({summary.get('ended_by')}), {summary.get('wall_seconds')} s, "
            f"{records.get('model_calls')} model calls, tools {records.get('tool_calls_by_name')}, tokens {records.get('tokens')}, "
            f"graph {((summary.get('snapshot') or {}).get('graph_sha256') or 'not hashed')[:12]}")
        return summary

    finished, last = state_of(earlier or [], cell_id)
    if earlier is not None:
        client = SrwClient(token_of_cell(cell_id))
        for job_id in jobs_left_running(earlier, cell_id):
            _, status = stop_job(client, job_id)
            say(f"job {job_id} of the interrupted pass: {status}")
            note({"event": "job_stopped", "job_id": job_id, "status": status, "ts": now()})
        try:
            tool_control(cell_id, "DELETE")           # a unit the interrupted pass left open
        except Exception as error:
            say(f"closing a unit left open failed: {error}")
    try:
        run_units(units, attempt=attempt, snapshot=lambda reason: tool_snapshot(cell_id, reason),
                  restore=lambda file, void: tool_restore(cell_id, file, void), note=note, log=say,
                  finished=finished, last=last, stop_on_error=args.stop_on_error, stop=STOP.is_set)
    except CellStopped as stopped:
        say(f"THIS CELL STOPS: {stopped}")
        note({"event": "cell_stopped", "reason": str(stopped), "ts": now()})


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--label", help="a name for this pass; part of the run id")
    parser.add_argument("--cells", nargs="+", help="cell ids, or 'all' for every enabled cell")
    parser.add_argument("--resume", metavar="RUN_ID", help="go on with an interrupted pass: cells, units and limits "
                        "come from its pass.json")
    parser.add_argument("--units", nargs="+", default=["pilot"], help="'main' (the 476 units of a main-run cell in their fixed order), 'pilot' (units.txt), 'dev5', or unit ids")
    parser.add_argument("--job", help="a job file other than construction.json: a name in experiments/harness/job/ (a test or "
                        "an anchor), or a path (a job file of Thesis B). --resume finds a file of that folder itself; "
                        "a file given by path has to be given again")
    parser.add_argument("--token-check-seconds", type=int, default=30, help="how often the driver adds up a running job's tokens")
    parser.add_argument("--stop-on-error", action="store_true", help="a cell stops after a unit that crashed twice")
    args = parser.parse_args()
    if args.job:
        # with --resume as well: a job file outside experiments/harness/job/ has to be named again. That it is
        # the file of the pass that goes on is checked below (name and hash against pass.json).
        use_job(Path(args.job) if "/" in args.job else jobdef.HERE / args.job)
    elif args.resume:
        named = (json.loads((OUT / args.resume / "pass.json").read_text(encoding="utf-8")).get("job") or {}).get("file") or {}
        if named:
            use_job(jobdef.HERE / next(iter(named)))
    # The limits are the job file's (experiments/harness/job/construction.json), not options: a pass runs
    # one hashed job. deadline: seconds per unit before the driver cancels the job; token stop: the driver
    # stops a job above this many tokens, input plus output (0: no stop); token report: it reports one above.
    args.deadline = JOB["driver"]["deadline_seconds"]
    args.max_tokens = JOB["driver"]["token_stop"]
    args.token_report = JOB["driver"]["token_report"]

    earlier: list[dict] | None = None
    if args.resume:
        pass_dir = OUT / args.resume
        meta = json.loads((pass_dir / "pass.json").read_text(encoding="utf-8"))
        if "unit_set" not in meta:
            raise SystemExit("this pass was started before 28 November 2026 and took no snapshots; it cannot go on")
        args.label, args.cells, args.units = meta["label"], meta["cells"], meta["unit_set"]
        if (limits(args), llm(args), args.deadline, args.max_tokens) != (
                meta["limits"], meta["llm"], meta["deadline"], meta["driver_token_stop"]):
            raise SystemExit("the limits given now are not those of the pass that is to go on (see its pass.json)")
        if JOB_RECORD != meta.get("job"):
            raise SystemExit("the job is not the one of the pass that is to go on (see its pass.json)")
        if EXPERT_RECORD != meta.get("expert"):
            raise SystemExit("the expert is not the one of the pass that is to go on (see its pass.json)")
        jobs = pass_dir / "jobs.jsonl"
        earlier = []
        lines = jobs.read_text(encoding="utf-8").splitlines() if jobs.exists() else []
        for number, line in enumerate(lines, 1):
            if not line.strip():
                continue
            try:
                earlier.append(json.loads(line))
            except json.JSONDecodeError:
                if number < len(lines):
                    raise
                # the driver was ended while it wrote this line: what it was about to record did not happen for --resume
                print(f"jobs.jsonl: the last line was cut off and is left out: {line[:120]}", flush=True)
    elif not (args.label and args.cells):
        parser.error("--label and --cells are needed, or --resume")
    unit_set = list(args.units)

    if args.cells == ["all"]:
        args.cells = [cell["id"] for cell in common.cells_config()["cells"] if cell.get("enabled")]
    if args.units == ["main"]:
        units = main_units()
    elif args.units == ["pilot"]:
        units = pilot_units()
    elif args.units == ["dev5"]:
        units = [development_unit(unit_id) for unit_id in DEV5]
    else:
        units = [development_unit(unit_id) for unit_id in args.units]
    health = tool_health()
    if health.get("status") != "ok":
        raise SystemExit(f"the database tool is not ready: {health}")
    missing = [cell for cell in args.cells if cell not in (health.get("cells") or [])] if isinstance(health.get("cells"), list) else []
    if missing:
        raise SystemExit(f"the database tool does not serve {missing}: {health}")
    if args.resume:
        run_id = args.resume
        if meta["units"] != [u["unit_id"] for u in units]:
            raise SystemExit("the units are not those of the pass that is to go on")
        meta.setdefault("resumed", []).append({"at": now(), "stack": stack_id(), "tool_health": health,
                                               "stop_on_error": args.stop_on_error})
        print(f"run {run_id} goes on: {len(args.cells)} cells, {len(units)} units each", flush=True)
    else:
        run_id = f"pilot-{args.label}-{datetime.datetime.now(datetime.timezone.utc):%Y%m%dT%H%M%SZ}"
        pass_dir = OUT / run_id
        (pass_dir / "srw").mkdir(parents=True)
        meta = {"run_id": run_id, "label": args.label, "cells": args.cells, "unit_set": unit_set,
                "units": [u["unit_id"] for u in units],
                "limits": limits(args), "llm": llm(args), "expert": EXPERT_RECORD, "job": JOB_RECORD, "deadline": args.deadline,
                "started_at": now(),
                "driver_token_stop": args.max_tokens, "driver_token_report": args.token_report,
                "stop_on_error": args.stop_on_error,
                "stack_at_start": stack_id(), "tool_health_at_start": health}
        print(f"run {run_id}: {len(args.cells)} cells side by side, {len(units)} units each; stack "
              f"{meta['stack_at_start'].get('stack_id')}", flush=True)
    (pass_dir / "pass.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
    results: dict = {}
    # daemon threads: a second Ctrl-C ends the driver at once instead of waiting for the cells
    threads = [threading.Thread(target=run_cell, args=(cell_id, units, run_id, pass_dir, args, results, earlier), name=cell_id,
                                daemon=True)
               for cell_id in args.cells]
    try:
        for thread in threads:
            thread.start()
            time.sleep(2)
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        STOP.set()
        meta.setdefault("stops", []).append({"asked_at": now()})
        (pass_dir / "pass.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
        print(f"{datetime.datetime.now():%H:%M:%S} asked to stop: no cell starts another unit; the units under way run to "
              f"their end. A second Ctrl-C ends the driver at once; go on later with --resume {run_id}", flush=True)
        try:
            for thread in threads:
                if thread.ident is not None:
                    thread.join()
        except KeyboardInterrupt:
            meta["stops"][-1]["at_once"] = now()
            (pass_dir / "pass.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
            print(f"{datetime.datetime.now():%H:%M:%S} stopped at once: jobs may still run and units be open; "
                  f"go on with --resume {run_id}", flush=True)
            return 130
    meta.update(ended_at=now(), stack_at_end=stack_id(), tool_health_at_end=tool_health())
    (pass_dir / "pass.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
    if STOP.is_set():
        print(f"run {run_id} stopped as asked; every unit under way has ended. Go on with --resume {run_id}", flush=True)
        return 130
    # A cell that stopped (or whose thread failed) leaves units without an end. Then the pass is not through,
    # and the driver must not say so: whoever started it (lanes.py) would go on to the next pass.
    lines = [json.loads(line) for line in (pass_dir / "jobs.jsonl").read_text(encoding="utf-8").splitlines() if line.strip()] \
        if (pass_dir / "jobs.jsonl").exists() else []
    left = units_left(lines, args.cells, [unit["unit_id"] for unit in units])
    meta["units_left"] = left
    (pass_dir / "pass.json").write_text(json.dumps(meta, indent=1, ensure_ascii=False), encoding="utf-8")
    if left:
        print(f"run {run_id} is NOT through: " + ", ".join(f"{cell} has {count} units left" for cell, count in left.items())
              + f". Look why (THIS CELL STOPS above), then go on with --resume {run_id}", flush=True)
        return 2
    print(f"run {run_id} ended; stack {meta['stack_at_end'].get('stack_id')}; folder {pass_dir}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
