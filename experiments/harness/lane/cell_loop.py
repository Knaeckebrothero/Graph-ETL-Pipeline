"""How a cell goes through its units, and what happens when a unit crashes.

The rule (decision on run order and isolation, 4 November 2026, as amended on 17 November): the graph is
written out and hashed after every unit; a unit that crashed is run once more from the state before it;
a unit that crashed twice is given up and the graph is set back to the state before it; a cell that was
interrupted goes on from its last snapshot, and that it did is logged.

A crash is a fault of the machinery: the driver failed, the job could not be created, the job ended in
a way nobody asked for, the job did not start, the driver's deadline ran out, or the database tool reported a fault in the
unit (a write nobody checked). A unit that ended on its own, or that the agent's own limits stopped
(tool calls, model calls, tokens, plain replies in a row), is no crash: what it stored stays in the
graph, and the unit is not run again.

This file knows nothing of the agent framework or of the database tool: `run_units` is handed the calls
it needs, so that the rule can be tested without either (test_cell_loop.py).
"""

from __future__ import annotations

from typing import Any, Callable

LIMITS = ("tool_call_limit", "model_call_limit", "token_limit", "plain_reply_limit")   # the agent's own limits
KEPT = ("verified", "target", "target_sha256", "sha256_before", "deleted", "created", "set_back", "ms", "snapshot")


class CellStopped(Exception):
    """The state of the cell's graph cannot be vouched for; a person has to look before it goes on."""


def crash_of(summary: dict) -> str | None:
    """Why this run of a unit counts as crashed, or None when it does not."""
    if summary.get("tool_fault"):
        return f"database tool: {summary['tool_fault']}"
    status = summary.get("status")
    if status in ("driver_error", "not_created"):
        return str(status)
    if summary.get("stopped_at") in LIMITS:
        return None
    if summary.get("stopped_at") == "deadline":
        return "the driver's deadline ran out"
    if summary.get("stopped_at") == "start_timeout":
        return "the job did not start"
    if status == "completed":
        return None
    return f"the job ended as {status}"


def run_units(units: list[dict], *, attempt: Callable[[dict, int, int], dict], snapshot: Callable[[str], dict | None],
              restore: Callable[[str, dict], dict], note: Callable[[dict], None], log: Callable[[str], None],
              finished: set[str] | None = None, last: dict | None = None, stop_on_error: bool = False,
              stop: Callable[[], bool] = lambda: False) -> None:
    """Run the units of one cell, in order.

    attempt(unit, index, number) -> the summary of one run of a unit; `snapshot` in it is what the database
        tool answered when the unit closed, `tool_fault` the fault it reported
    snapshot(reason) -> a snapshot outside a unit, or None when the tool keeps none (then nothing is run again)
    restore(file, void) -> what the database tool answered to a restore
    note(entry) -> one line of the pass's list of jobs
    finished, last: for a pass that goes on after an interruption: the units that are done, and the cell's
        last snapshot
    stop() -> True once the pass has been asked to stop: no unit is started after that, also not a second
        run of a crashed one (its graph is already set back, so --resume runs it from there)
    """
    finished = finished or set()
    base = snapshot("resume" if last else "pass_start")
    keeps = base is not None
    if keeps and "error" in base:
        raise CellStopped(f"no snapshot at the start: {base['error']}")
    if last and keeps:
        entry = {"event": "resumed", "last_snapshot": last.get("file"), "graph_sha256": base["graph_sha256"],
                 "restored": base["graph_sha256"] != last.get("graph_sha256")}
        if entry["restored"]:                        # the graph moved on after the last snapshot: a unit was under way
            restored = restore(last["file"], {"reason": "resume: the graph is not in the state of the last snapshot"})
            entry["restore"] = {key: restored.get(key) for key in KEPT}
            note(entry)
            if not restored.get("verified"):
                raise CellStopped(f"the restore to {last.get('file')} could not be proved")
            base = restored["snapshot"]
        else:
            note(entry)
        log(f"resumed from {last.get('file')}" + (", graph set back to it" if entry["restored"] else ", graph unchanged"))
    previous = base

    for index, unit in enumerate(units, 1):
        if unit["unit_id"] in finished:
            continue
        for number in (1, 2):
            if stop():
                log(f"asked to stop: unit {unit['unit_id']} is not started" + (" again" if number > 1 else ""))
                note({"event": "stopped", "before_unit": unit["unit_id"], "attempt": number})
                return
            summary = attempt(unit, index, number)
            summary["attempt"] = number
            reason = crash_of(summary)
            taken = summary.get("snapshot")
            if reason is None:
                summary["outcome"] = f"abandoned: {summary['stopped_at']}" if summary.get("stopped_at") else "done"
                note(summary)
                if keeps:
                    if not taken or "error" in taken:
                        raise CellStopped(f"no snapshot after unit {unit['unit_id']}: {(taken or {}).get('error')}")
                    previous = taken
                break
            summary["crash"] = reason
            if not keeps:
                summary["outcome"] = "crashed; not run again, because the database tool keeps no snapshots"
                note(summary)
                break
            log(f"crashed ({reason}); setting the graph back to {previous['file']}")
            try:
                restored = restore(previous["file"], {"unit_id": unit["unit_id"], "attempt": number, "reason": reason})
            except Exception as error:
                summary["outcome"] = f"crashed; the restore failed: {type(error).__name__}: {error}"
                note(summary)
                raise CellStopped(summary["outcome"]) from error
            summary["restore"] = {key: restored.get(key) for key in KEPT}
            summary["outcome"] = "void: crashed, run again" if number == 1 else "abandoned: crashed twice"
            note(summary)
            if not restored.get("verified"):
                raise CellStopped(f"the restore to {previous['file']} could not be proved")
            previous = restored["snapshot"]
            if number == 2 and stop_on_error:
                raise CellStopped(f"unit {unit['unit_id']} crashed twice")


def state_of(lines: list[dict], cell_id: str) -> tuple[set[str], dict | None]:
    """From the list of jobs of an interrupted pass: the units of a cell that are done, and its last snapshot."""
    finished: set[str] = set()
    last: dict | None = None
    for entry in lines:
        if entry.get("cell") != cell_id:
            continue
        outcome = str(entry.get("outcome") or "")
        if entry.get("unit_id") and (outcome == "done" or outcome.startswith("abandoned")):
            finished.add(entry["unit_id"])
        if entry.get("crash"):                       # what a crashed run left is no state to go on from
            restore = entry.get("restore") or {}
            taken = restore.get("snapshot") if restore.get("verified") else None
        else:
            taken = (entry.get("restore") or {}).get("snapshot") or entry.get("snapshot")
        if isinstance(taken, dict) and taken.get("file") and "error" not in taken:
            last = taken
    return finished, last


def units_left(lines: list[dict], cells: list[str], unit_ids: list[str]) -> dict[str, int]:
    """Per cell of a pass, how many of its units have no end yet (neither done nor given up). A cell that
    stopped, or whose part of the driver failed, is in it; a pass with nothing in it is through."""
    left: dict[str, int] = {}
    for cell_id in cells:
        finished, _ = state_of(lines, cell_id)
        missing = sum(1 for unit_id in unit_ids if unit_id not in finished)
        if missing:
            left[cell_id] = missing
    return left


def jobs_left_running(lines: list[dict], cell_id: str) -> list[str]:
    """Jobs of a cell that the interrupted pass created and never saw end."""
    created = [entry["job_id"] for entry in lines if entry.get("cell") == cell_id and entry.get("event") == "job_created"]
    ended = {entry.get("job_id") for entry in lines if entry.get("cell") == cell_id and entry.get("event") is None}
    return [job_id for job_id in created if job_id not in ended]
