#!/usr/bin/env python3
"""Run the passes of one lane, one step after another.

    PILOT_CELLS=cells.main.json python3 lanes.py deploy/pilot/lanes.main.json deepseek
    python3 lanes.py deploy/pilot/lanes.test.json api --tag 20261211
    python3 lanes.py deploy/pilot/lanes.main.json --list          # every lane, what is done and what comes next

A lane is what one backend carries at a time: the station, the GPUs, an API. A plan file names the lanes;
a lane is a list of steps, a step a list of passes. The steps of a lane run in order, the passes of one
step side by side, each as its own drive.py (one pass = one job file = one model). Different lanes are
started side by side, one runner each.

The same command starts a lane and takes it up again: a pass that has ended is left alone (the runner
notes it in deploy/pilot/run/lanes/<label>.done), one that was interrupted goes on with drive.py --resume,
one that has not started is started. A pass that ends with an error stops its lane after the other passes
of the step have ended. The driver ends with an error also when one of its cells stopped, so a cell that
stopped is never counted as done.

A plan with "stop_on_error": true starts every driver with --stop-on-error: a cell stops after a unit that
crashed twice. If a backend or SRW is down, each cell then gives up one unit and waits, instead of giving
up one unit after another.

To stop a lane gently, send the runner SIGINT (a service: systemctl --user kill -s SIGINT
--kill-whom=main lane-<name>). It hands the signal on: no cell starts another unit, the units under way
run to their end, and the runner ends when the drivers have. A second SIGINT ends the drivers at once.

The plan names its cells file ("cells_file"), and the runner refuses to run it against another one
(PILOT_CELLS), so a plan of the main run cannot be run on test cells or the reverse.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[2]
PILOT = REPO / "deploy" / "pilot"
JOBS = REPO / "experiments" / "harness" / "job"
RUN_ID = re.compile(r"pilot-(?P<label>.+)-\d{8}T\d{6}Z")


def job_path(job: str) -> Path:
    """As drive.py reads --job: a name in experiments/harness/job/, or a path from the repository's root."""
    return (REPO / job) if "/" in job else JOBS / job


def load_plan(path: Path, tag: str | None = None, foreign_jobs: bool = True) -> dict:
    """The plan with its labels tagged, checked against its cells file. Every fault is listed. A job file
    of another checkout (a path that starts with ../) is looked for unless foreign_jobs is false."""
    plan = json.loads(path.read_text(encoding="utf-8"))
    cells = {cell["id"] for cell in json.loads((PILOT / plan["cells_file"]).read_text(encoding="utf-8"))["cells"]
             if cell.get("enabled")}
    faults, seen_cells, seen_labels = [], {}, set()
    for lane, steps in plan["lanes"].items():
        for step in steps:
            for entry in step:
                if tag:
                    entry["label"] = f"{entry['label']}-{tag}"
                label = entry["label"]
                if label in seen_labels:
                    faults.append(f"label {label} is used twice")
                seen_labels.add(label)
                if not re.fullmatch(r"[a-z0-9]+(-[a-z0-9]+)*", label):
                    faults.append(f"label {label!r}: lower-case letters, digits and hyphens")
                for cell in entry["cells"]:
                    if cell not in cells:
                        faults.append(f"{label}: {cell} is not an enabled cell of {plan['cells_file']}")
                    if cell in seen_cells:
                        faults.append(f"{cell} is in two passes ({seen_cells[cell]} and {label})")
                    seen_cells[cell] = label
                if entry.get("job") and (foreign_jobs or not entry["job"].startswith("../")) and not job_path(entry["job"]).is_file():
                    faults.append(f"{label}: no job file {job_path(entry['job'])}")
                if plan.get("stop_on_error"):
                    entry["stop_on_error"] = True
    if faults:
        raise SystemExit(f"{path.name}:\n  " + "\n  ".join(faults))
    return plan


def state_of(label: str, out: Path, done: Path) -> tuple[str, str | None]:
    """('done' | 'resume' | 'new', run id). The newest pass folder of the label that has a pass.json goes on."""
    marker = done / f"{label}.done"
    if marker.is_file():
        return "done", json.loads(marker.read_text(encoding="utf-8")).get("run_id")
    runs = sorted(folder.name for folder in out.glob(f"pilot-{label}-*")
                  if (match := RUN_ID.fullmatch(folder.name)) and match["label"] == label and (folder / "pass.json").is_file())
    return ("resume", runs[-1]) if runs else ("new", None)


def command(entry: dict, state: str, run_id: str | None) -> list[str]:
    units = entry.get("units", "main")
    job = ["--job", entry["job"]] if entry.get("job") else []
    job += ["--stop-on-error"] if entry.get("stop_on_error") else []
    if state == "resume":
        return [sys.executable, str(HERE / "drive.py"), "--resume", run_id, *job]
    return [sys.executable, str(HERE / "drive.py"), "--label", entry["label"], "--cells", *entry["cells"],
            "--units", *([units] if isinstance(units, str) else units), *job]


def say(text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} lane: {text}", flush=True)


def run_lane(plan: dict, lane: str, out: Path, done: Path, dry_run: bool = False) -> int:
    done.mkdir(parents=True, exist_ok=True)
    stopping = {"signals": 0}
    children: dict[str, subprocess.Popen] = {}

    def hand_on(signum, frame) -> None:
        stopping["signals"] += 1
        say("asked to stop: the signal goes on to the drivers" if stopping["signals"] == 1 else "asked again: the drivers end at once")
        for child in children.values():
            if child.poll() is None:
                child.send_signal(signal.SIGINT)

    if not dry_run:
        signal.signal(signal.SIGINT, hand_on)
        signal.signal(signal.SIGTERM, hand_on)
    steps = plan["lanes"][lane]
    for number, step in enumerate(steps, 1):
        todo = []
        for entry in step:
            state, run_id = state_of(entry["label"], out, done)
            if dry_run or state == "done":
                say(f"step {number}/{len(steps)} {entry['label']}: {state}" + (f" ({run_id})" if run_id else "")
                    + ("" if state == "done" else "  " + " ".join(command(entry, state, run_id))))
            if state != "done":
                todo.append((entry, state, run_id))
        if dry_run or not todo:
            continue
        if stopping["signals"]:
            return 130
        children.clear()
        for entry, state, run_id in todo:
            say(f"step {number}/{len(steps)} {entry['label']}: {'goes on' if state == 'resume' else 'starts'}, {len(entry['cells'])} cells")
            children[entry["label"]] = subprocess.Popen(command(entry, state, run_id), cwd=REPO)
            time.sleep(1)                     # two passes started in the same second would get folders that sort alike
        codes = {label: child.wait() for label, child in children.items()}
        for (entry, _, _) in todo:
            code = codes[entry["label"]]
            if code == 0:
                newest = state_of(entry["label"], out, done)[1]
                (done / f"{entry['label']}.done").write_text(json.dumps({"run_id": newest, "at": time.strftime("%Y-%m-%dT%H:%M:%S%z")}) + "\n",
                                                             encoding="utf-8")
                say(f"{entry['label']} has ended ({newest})")
            else:
                say(f"{entry['label']} ended with code {code}" + (" (stopped as asked)" if code == 130 else
                                                                  " (a cell did not come to the end of its units)" if code == 2 else ""))
        if any(codes.values()):
            return 130 if stopping["signals"] and set(codes.values()) <= {0, 130} else 1
    if not dry_run:
        say(f"lane {lane}: every step has ended")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("plan", type=Path, help="a plan file, e.g. deploy/pilot/lanes.main.json")
    parser.add_argument("lane", nargs="?", help="the lane to run")
    parser.add_argument("--tag", help="added to every label, so that a rehearsal can be run again under a new name")
    parser.add_argument("--dry-run", action="store_true", help="say what would be started, start nothing")
    parser.add_argument("--list", action="store_true", help="every lane of the plan with the state of its passes")
    args = parser.parse_args()
    plan = load_plan(args.plan, args.tag)
    sys.path.insert(0, str(HERE))
    from common import OUT, PILOT_RUN         # noqa: E402  (reads PILOT_CELLS)
    chosen = os.environ.get("PILOT_CELLS", "cells.json")
    if chosen != plan["cells_file"]:
        raise SystemExit(f"{args.plan.name} is a plan for {plan['cells_file']}, but PILOT_CELLS names {chosen}")
    done = PILOT_RUN / "lanes"
    if args.list or not args.lane:
        for lane in plan["lanes"]:
            print(f"lane {lane}")
            run_lane(plan, lane, OUT, done, dry_run=True)
        return 0
    if args.lane not in plan["lanes"]:
        raise SystemExit(f"{args.plan.name} has the lanes {', '.join(plan['lanes'])}, not {args.lane}")
    return run_lane(plan, args.lane, OUT, done, dry_run=args.dry_run)


if __name__ == "__main__":
    sys.exit(main())
