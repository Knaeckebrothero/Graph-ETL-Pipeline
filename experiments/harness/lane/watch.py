#!/usr/bin/env python3
"""What a run looks like right now, for whoever watches it, a person or an agent. Reads only.

    PILOT_CELLS=cells.main.json python3 watch.py deploy/pilot/lanes.main.json
    python3 watch.py deploy/pilot/lanes.test.json --tag 20261211 --service "lane-test-{lane}-20261211"

Per lane: its service, the step it is in, and for every cell of a pass under way how many units have an
end, how many were given up, how many crashed once and were run again, when the cell last moved and what
it runs now. Then the health of what the run stands on (database tool, SRW, disk, memory). Under ALERTS:
what needs a look now. Under NOTES: what is worth telling but needs nothing done. Ends with 1 when there
is an alert, else with 0.

An alert is raised when
  - a cell has stopped (the driver's THIS CELL STOPS); the alert says how its last crashed run ended,
  - a lane has passes left, was started, and its service does not run,
  - a cell has not moved for longer than a unit may take (start time-out and deadline, plus ten minutes),
  - three or more runs of units crashed in a pass within the last hour,
  - the database tool or SRW does not answer as healthy, or the tool does not serve a cell of the plan,
  - less than 200 GB are free where the records go, or less than 50 GB of memory.
What to do then is in deploy/pilot/MAIN-RUN.md, "Watching a run".
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import lanes  # noqa: E402
from cell_loop import state_of  # noqa: E402

START_TIMEOUT = 1200          # as in drive.py: seconds a job may wait before it starts
SLACK = 600                   # on top of start time-out and deadline before a silent cell is an alert
CRASHES_AN_HOUR = 3
DISK_GB, MEMORY_GB = 200, 50


def moment(text: str | None) -> datetime.datetime | None:
    try:
        return datetime.datetime.fromisoformat(str(text).replace("Z", "+00:00")) if text else None
    except ValueError:
        return None


def read_lines(path: Path) -> list[dict]:
    """The list of jobs of a pass; a last line the driver is still writing is left out."""
    lines = []
    for line in (path.read_text(encoding="utf-8").splitlines() if path.exists() else []):
        try:
            lines.append(json.loads(line))
        except ValueError:
            pass
    return lines


def cell_view(lines: list[dict], cell_id: str, unit_ids: list[str], at: datetime.datetime) -> dict:
    """What the list of jobs says about one cell."""
    own = [entry for entry in lines if entry.get("cell") == cell_id]
    finished, _ = state_of(lines, cell_id)
    outcomes = [str(entry.get("outcome") or "") for entry in own if entry.get("event") is None]
    times = [when for entry in own for key in ("ts", "created_at", "ended_at", "unit_closed_at") if (when := moment(entry.get(key)))]
    crashes = [when for entry in own if entry.get("event") is None and entry.get("crash")
               and (when := moment(entry.get("unit_closed_at") or entry.get("ended_at")))]
    ended_jobs = {entry.get("job_id") for entry in own if entry.get("event") in (None, "job_stopped")}
    running = [entry for entry in own if entry.get("event") == "job_created" and entry["job_id"] not in ended_jobs]
    stopped = own[-1].get("reason") if own and own[-1].get("event") == "cell_stopped" else None
    crashed = [entry for entry in own if entry.get("event") is None and entry.get("crash")]
    why = " ".join(f"{crashed[-1]['crash']}; SRW: {crashed[-1].get('error_message') or 'no error text'}".split())[:300] if crashed else None
    last = max(times) if times else None
    return {"cell": cell_id, "ended": len([unit for unit in unit_ids if unit in finished]), "of": len(unit_ids),
            "given_up": sum(outcome == "abandoned: crashed twice" for outcome in outcomes),
            "stopped_at_a_limit": sum(outcome.startswith("abandoned: ") and outcome != "abandoned: crashed twice" for outcome in outcomes),
            "run_again": sum(outcome.startswith("void") for outcome in outcomes),
            "crashes_last_hour": sum((at - when).total_seconds() <= 3600 for when in crashes),
            "last": last, "silent_minutes": round((at - last).total_seconds() / 60) if last else None,
            "running": (running[-1]["unit_id"], moment(running[-1].get("ts"))) if running and not stopped else None,
            "stopped": stopped, "last_crash": why}


def cell_alerts(views: list[dict], label: str, deadline: int, lane_runs: bool) -> list[str]:
    """What the cells of one pass give reason to look at."""
    found = []
    for view in views:
        if view["stopped"]:
            found.append(f"{view['cell']} ({label}) has STOPPED with {view['of'] - view['ended']} units left: {view['stopped']}"
                         + (f" (its last crash: {view['last_crash']})" if view.get("last_crash") else ""))
        elif lane_runs and view["ended"] < view["of"] and view["silent_minutes"] is not None \
                and view["silent_minutes"] * 60 > START_TIMEOUT + deadline + SLACK:
            found.append(f"{view['cell']} ({label}) has not moved for {view['silent_minutes']} minutes")
    crashed = sum(view["crashes_last_hour"] for view in views)
    if crashed >= CRASHES_AN_HOUR:
        found.append(f"{label}: {crashed} runs of units crashed within the last hour")
    return found


def cell_notes(views: list[dict], label: str) -> list[str]:
    found = []
    for key, text in (("given_up", "given up after two crashes"), ("run_again", "crashed once and run again"),
                      ("stopped_at_a_limit", "stopped at one of the agent's limits")):
        cells = {view["cell"]: view[key] for view in views if view[key]}
        if cells:
            found.append(f"{label}: {sum(cells.values())} units {text} (" + ", ".join(f"{cell} {count}" for cell, count in cells.items()) + ")")
    return found


def service_of(unit: str) -> dict:
    """The state of a lane's service, or 'unknown' where systemd is not to be asked."""
    try:
        shown = subprocess.run(["systemctl", "--user", "show", unit, "-p", "ActiveState", "-p", "Result", "-p", "ExecMainStatus",
                                "-p", "ActiveEnterTimestamp"], capture_output=True, text=True, timeout=20)
        fields = dict(line.split("=", 1) for line in shown.stdout.splitlines() if "=" in line)
        return {"state": fields.get("ActiveState") or "unknown", "result": fields.get("Result"), "code": fields.get("ExecMainStatus"),
                "since": fields.get("ActiveEnterTimestamp")}
    except (OSError, subprocess.SubprocessError):
        return {"state": "unknown", "result": None, "code": None, "since": None}


def clock(when: datetime.datetime | None) -> str:
    return when.astimezone().strftime("%H:%M") if when else "-"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("plan", type=Path, help="a plan file, e.g. deploy/pilot/lanes.main.json")
    parser.add_argument("--tag", help="the tag the lanes were started with (a rehearsal)")
    parser.add_argument("--service", default="lane-{lane}", help="the name of a lane's service; {lane} is its name")
    args = parser.parse_args()
    plan = lanes.load_plan(args.plan, args.tag)
    from common import OUT, PILOT_RUN, SRW_ENV, SrwClient, tool_health         # noqa: E402  (reads PILOT_CELLS)
    chosen = os.environ.get("PILOT_CELLS", "cells.json")
    if chosen != plan["cells_file"]:
        raise SystemExit(f"{args.plan.name} is a plan for {plan['cells_file']}, but PILOT_CELLS names {chosen}")
    at = datetime.datetime.now(datetime.timezone.utc)
    alerts, notes = [], []
    print(f"{at.astimezone():%Y-%m-%d %H:%M}  {args.plan.name} on {plan['cells_file']}")

    for lane, steps in plan["lanes"].items():
        states = [[(entry, *lanes.state_of(entry["label"], OUT, PILOT_RUN / "lanes")) for entry in step] for step in steps]
        flat = [item for step in states for item in step]
        started = any(state != "new" for _, state, _ in flat)
        left = any(state != "done" for _, state, _ in flat)
        service = service_of(args.service.format(lane=lane))
        runs = service["state"] in ("active", "activating")
        current = next((number for number, step in enumerate(states, 1) if any(state != "done" for _, state, _ in step)), None)
        print(f"\nlane {lane}: " + ("every step has ended" if not left else f"step {current} of {len(steps)}" if started else "not started")
              + f"; service {args.service.format(lane=lane)} {service['state']}"
              + (f" (result {service['result']}, code {service['code']})" if service["state"] in ("failed", "inactive") and started and left else ""))
        if started and left and not runs and service["state"] != "unknown":
            alerts.append(f"lane {lane} has passes left and its service does not run ({service['state']}, result {service['result']}, "
                          f"code {service['code']})")
        for entry, state, run_id in (states[current - 1] if current else []):
            if state != "resume":
                print(f"  {entry['label']}: {'done' if state == 'done' else 'not started'}")
                continue
            meta = json.loads((OUT / run_id / "pass.json").read_text(encoding="utf-8"))
            lines = read_lines(OUT / run_id / "jobs.jsonl")
            views = [cell_view(lines, cell, meta["units"], at) for cell in meta["cells"]]
            begun = moment(meta.get("started_at"))
            print(f"  {entry['label']}: {run_id}, started {begun.astimezone():%a %H:%M}" if begun else f"  {entry['label']}: {run_id}")
            print(f"    {'cell':<26}{'ended':>9}{'given up':>10}{'run again':>11}{'last move':>11}  now")
            slowest = None
            for view in views:
                now_ = f"STOPPED: {view['stopped']}" if view["stopped"] else "through" if view["ended"] == view["of"] else \
                    f"{view['running'][0]} since {clock(view['running'][1])}" if view["running"] else "between units"
                print(f"    {view['cell']:<26}{str(view['ended']) + '/' + str(view['of']):>9}{view['given_up']:>10}{view['run_again']:>11}"
                      f"{clock(view['last']):>11}  {now_}")
                if begun and view["ended"] and view["last"] and view["ended"] < view["of"]:
                    ends = view["last"] + (view["last"] - begun) / view["ended"] * (view["of"] - view["ended"])
                    slowest = max(slowest, ends) if slowest else ends
            if slowest and not any(view["stopped"] for view in views):  # a stopped cell is through when somebody starts it again
                print(f"    at the pace so far the slowest cell is through {slowest.astimezone():%a %d %b %H:%M} (if nothing stops in between)")
            alerts += cell_alerts(views, entry["label"], int(meta.get("deadline") or 3600), runs or service["state"] == "unknown")
            notes += cell_notes(views, entry["label"])

    health = tool_health()
    served = health.get("cells") if isinstance(health.get("cells"), list) else []
    missing = sorted({cell for steps in plan["lanes"].values() for step in steps for entry in step for cell in entry["cells"]} - set(served))
    client = SrwClient(SRW_ENV["SRW_TOKEN"])
    srw_code, srw = client.call("GET", "/health", timeout=20)
    _, version = client.call("GET", "/version", timeout=20)
    free_gb = shutil.disk_usage(PILOT_RUN).free / 1e9
    memory = {line.split(":")[0]: int(line.split()[1]) / 1e6 for line in Path("/proc/meminfo").read_text().splitlines()[:5]}
    print(f"\nhealth: database tool {health.get('status')} ({len(served)} cells); SRW {srw.get('status') if srw_code == 200 else srw_code}"
          f" {version.get('release_version', '')} {str(version.get('source_revision', ''))[:8]}; {free_gb:,.0f} GB free for the records; "
          f"{memory.get('MemAvailable', 0):,.0f} GB of memory available")
    if health.get("status") != "ok":
        alerts.append(f"the database tool does not answer as healthy: {json.dumps(health)[:200]}")
    elif missing:
        alerts.append(f"the database tool does not serve {len(missing)} cells of the plan: {', '.join(missing[:6])}")
    if srw_code != 200 or srw.get("status") != "ok":
        alerts.append(f"SRW does not answer as healthy: {srw_code} {json.dumps(srw)[:200]}")
    if free_gb < DISK_GB:
        alerts.append(f"only {free_gb:,.0f} GB free where the records go")
    if memory.get("MemAvailable", MEMORY_GB) < MEMORY_GB:
        alerts.append(f"only {memory['MemAvailable']:,.0f} GB of memory available")

    print("\nALERTS" + ("" if alerts else ": none"))
    for text in alerts:
        print(f"  - {text}")
    print("NOTES" + ("" if notes else ": none"))
    for text in notes:
        print(f"  - {text}")
    return 1 if alerts else 0


if __name__ == "__main__":
    sys.exit(main())
