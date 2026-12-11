"""The rule for a cell's units (cell_loop.py), with a stand-in for the agent framework and the database tool.

    python -m pytest experiments/harness/lane -q

The stand-in keeps the graph as a list of the units that wrote into it. That the real tool's snapshot and
restore do what they say is tested against the stores (dbtool/tests/test_snapshot_*.py).
"""
import hashlib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from cell_loop import CellStopped, crash_of, jobs_left_running, run_units, state_of, units_left  # noqa: E402

UNITS = [{"unit_id": name} for name in ("u1", "u2", "u3")]


class Cell:
    """A graph that every run of a unit writes into, snapshots of it, and how each run is to end."""

    def __init__(self, endings=None, keeps=True, restore_works=True, snapshot_works=True):
        self.graph: list[str] = []
        self.endings = endings or {}                 # (unit, number) -> what the summary says
        self.keeps, self.restore_works, self.snapshot_works = keeps, restore_works, snapshot_works
        self.snapshots: dict[str, list[str]] = {}
        self.notes: list[dict] = []
        self.restores: list[tuple[str, dict]] = []
        self.said: list[str] = []

    def take(self, label: str) -> dict:
        file = f"{len(self.snapshots) + 1:06d}-{label}"
        self.snapshots[file] = list(self.graph)
        return {"file": file, "graph_sha256": hashlib.sha256(" ".join(self.graph).encode()).hexdigest()}

    def snapshot(self, reason: str):
        return self.take(reason) if self.keeps else None

    def attempt(self, unit: dict, index: int, number: int) -> dict:
        ending = self.endings.get((unit["unit_id"], number), {"status": "completed"})
        self.graph.append(f"{unit['unit_id']}#{number}")                       # every run leaves something
        taken = (self.take(unit["unit_id"]) if self.snapshot_works else {"error": "store down"}) if self.keeps else None
        return {"cell": "c", "unit_id": unit["unit_id"], "snapshot": taken, **ending}

    def restore(self, file: str, void: dict) -> dict:
        self.restores.append((file, void))
        self.graph = list(self.snapshots[file])
        return {"verified": self.restore_works, "target": file, "snapshot": self.take("restore")}

    def run(self, units=UNITS, **more):
        run_units(units, attempt=self.attempt, snapshot=self.snapshot, restore=self.restore,
                  note=self.notes.append, log=self.said.append, **more)

    def outcomes(self):
        return [(note["unit_id"], note["attempt"], note["outcome"]) for note in self.notes if "outcome" in note]


def test_what_counts_as_a_crash():
    assert crash_of({"status": "completed"}) is None
    for limit in ("tool_call_limit", "model_call_limit", "token_limit", "plain_reply_limit"):
        assert crash_of({"status": "failed", "stopped_at": limit}) is None           # the agent's own limits
    assert crash_of({"status": "cancelled", "stopped_at": "deadline"}) == "the driver's deadline ran out"
    assert crash_of({"status": "cancelled", "stopped_at": "start_timeout"}) == "the job did not start"
    assert crash_of({"status": "failed"}) == "the job ended as failed"
    assert crash_of({"status": "pending_review"}) == "the job ended as pending_review"
    assert crash_of({"status": "driver_error"}) == "driver_error" and crash_of({"status": "not_created"}) == "not_created"
    # a write nobody checked makes the unit void, however the job ended
    assert crash_of({"status": "completed", "tool_fault": "The store is not checking writes"}).startswith("database tool:")


def test_units_that_end_on_their_own_run_once_and_the_graph_is_never_set_back():
    cell = Cell()
    cell.run()
    assert cell.outcomes() == [("u1", 1, "done"), ("u2", 1, "done"), ("u3", 1, "done")]
    assert cell.graph == ["u1#1", "u2#1", "u3#1"] and cell.restores == []
    assert list(cell.snapshots)[0] == "000001-pass_start"


def test_a_unit_stopped_at_a_limit_keeps_what_it_stored_and_is_not_run_again():
    cell = Cell({("u2", 1): {"status": "failed", "stopped_at": "tool_call_limit"}})
    cell.run()
    assert cell.outcomes() == [("u1", 1, "done"), ("u2", 1, "abandoned: tool_call_limit"), ("u3", 1, "done")]
    assert cell.graph == ["u1#1", "u2#1", "u3#1"] and cell.restores == []


def test_a_crashed_unit_is_run_once_more_from_the_state_before_it():
    cell = Cell({("u2", 1): {"status": "failed"}})
    cell.run()
    assert cell.outcomes() == [("u1", 1, "done"), ("u2", 1, "void: crashed, run again"), ("u2", 2, "done"), ("u3", 1, "done")]
    assert cell.graph == ["u1#1", "u2#2", "u3#1"]                                 # nothing of the first run is left
    ((file, void),) = cell.restores
    assert file == "000002-u1" and void == {"unit_id": "u2", "attempt": 1, "reason": "the job ended as failed"}
    crashed = cell.notes[1]
    assert crashed["crash"] == "the job ended as failed" and crashed["restore"]["verified"]


def test_a_unit_that_crashes_twice_is_given_up_and_the_graph_set_back():
    cell = Cell({("u2", 1): {"status": "driver_error"}, ("u2", 2): {"status": "completed", "tool_fault": "hook missing"}})
    cell.run()
    assert cell.outcomes() == [("u1", 1, "done"), ("u2", 1, "void: crashed, run again"),
                               ("u2", 2, "abandoned: crashed twice"), ("u3", 1, "done")]
    assert cell.graph == ["u1#1", "u3#1"] and len(cell.restores) == 2
    assert cell.restores[1][0] == "000004-restore"                                # the state the first restore left
    with pytest.raises(CellStopped, match="crashed twice"):
        Cell({("u1", 1): {"status": "failed"}, ("u1", 2): {"status": "failed"}}).run(stop_on_error=True)


def test_without_snapshots_a_crashed_unit_is_not_run_again():
    cell = Cell({("u2", 1): {"status": "failed"}}, keeps=False)
    cell.run()
    assert [outcome for _, _, outcome in cell.outcomes()] == [
        "done", "crashed; not run again, because the database tool keeps no snapshots", "done"]
    assert cell.graph == ["u1#1", "u2#1", "u3#1"]


def test_a_cell_stops_when_its_state_cannot_be_vouched_for():
    unproved = Cell({("u1", 1): {"status": "failed"}}, restore_works=False)
    with pytest.raises(CellStopped, match="could not be proved"):
        unproved.run()
    assert unproved.outcomes() == [("u1", 1, "void: crashed, run again")]         # u1 is not run again, u2 never starts
    unhashed = Cell(snapshot_works=False)
    with pytest.raises(CellStopped, match="no snapshot after unit u1"):
        unhashed.run()


def test_a_pass_goes_on_where_it_was_interrupted():
    first = Cell()
    first.run(UNITS[:2])                                                          # then the machine went down
    lines = first.notes + [{"event": "job_created", "cell": "c", "unit_id": "u3", "job_id": "j3"}]
    assert jobs_left_running(lines, "c") == ["j3"] and jobs_left_running(lines, "other") == []
    finished, last = state_of(lines, "c")
    assert finished == {"u1", "u2"} and last["file"] == "000003-u2"
    # the graph is as the last snapshot left it: nothing is set back
    first.notes.clear()
    first.run(finished=finished, last=last)
    assert first.outcomes() == [("u3", 1, "done")] and first.restores == []
    assert first.notes[0]["event"] == "resumed" and first.notes[0]["restored"] is False
    # the graph moved on after the last snapshot (u3 was under way): it is set back first
    moved = Cell()
    moved.run(UNITS[:2])
    finished, last = state_of(moved.notes, "c")
    moved.graph.append("half of u3")
    moved.notes.clear()
    moved.run(finished=finished, last=last)
    assert moved.graph == ["u1#1", "u2#1", "u3#1"] and moved.restores[0][0] == "000003-u2"
    assert moved.notes[0]["event"] == "resumed" and moved.notes[0]["restored"] and moved.notes[0]["restore"]["verified"]


def test_what_a_crashed_run_left_is_no_state_to_go_on_from():
    done = {"cell": "c", "unit_id": "u1", "outcome": "done", "snapshot": {"file": "1", "graph_sha256": "a"}}
    crashed = {"cell": "c", "unit_id": "u2", "outcome": "crashed; the restore failed: x", "crash": "x",
               "snapshot": {"file": "2", "graph_sha256": "b"}}
    assert state_of([done, crashed], "c") == ({"u1"}, {"file": "1", "graph_sha256": "a"})
    set_back = {**crashed, "outcome": "void: crashed, run again",
                "restore": {"verified": True, "snapshot": {"file": "3", "graph_sha256": "a"}}}
    assert state_of([done, set_back], "c") == ({"u1"}, {"file": "3", "graph_sha256": "a"})
    given_up = {**set_back, "outcome": "abandoned: crashed twice"}
    assert state_of([done, set_back, given_up], "c")[0] == {"u1", "u2"}


def test_a_cell_asked_to_stop_starts_no_further_unit_and_goes_on_from_there():
    asked = []
    cell = Cell()
    original = cell.attempt
    def attempt(unit, index, number):
        summary = original(unit, index, number)
        if unit["unit_id"] == "u1":
            asked.append(True)                        # Ctrl-C while u1 runs: u1 runs to its end
        return summary
    cell.attempt = attempt
    cell.run(stop=lambda: bool(asked))
    assert cell.outcomes() == [("u1", 1, "done")] and cell.graph == ["u1#1"]
    assert {"event": "stopped", "before_unit": "u2", "attempt": 1} in cell.notes
    finished, last = state_of([dict(note, cell="c") for note in cell.notes], "c")
    assert finished == {"u1"} and last["file"] == "000002-u1"


def test_a_crashed_unit_is_not_run_again_once_the_pass_is_asked_to_stop():
    cell = Cell(endings={("u1", 1): {"status": "failed"}})
    cell.run(stop=lambda: bool(cell.restores))       # asked to stop while the first run of u1 crashed
    assert cell.outcomes() == [("u1", 1, "void: crashed, run again")] and cell.graph == []
    assert {"event": "stopped", "before_unit": "u1", "attempt": 2} in cell.notes
    finished, last = state_of([dict(note, cell="c") for note in cell.notes], "c")
    assert finished == set() and last["file"] == "000003-restore"


def test_a_pass_is_through_only_when_every_unit_of_every_cell_has_an_end():
    ids = [unit["unit_id"] for unit in UNITS]
    whole = Cell({("u2", 1): {"status": "failed"}, ("u2", 2): {"status": "failed"}})
    whole.run()                                                          # u2 is given up, the cell goes on: every unit has an end
    assert units_left(whole.notes, ["c"], ids) == {}
    stopped = Cell({("u2", 1): {"status": "failed"}, ("u2", 2): {"status": "failed"}})
    with pytest.raises(CellStopped):
        stopped.run(stop_on_error=True)                                  # as when a backend is down: one unit given up, then the cell waits
    assert stopped.outcomes()[-1] == ("u2", 2, "abandoned: crashed twice") and stopped.graph == ["u1#1"]
    assert units_left(stopped.notes, ["c"], ids) == {"c": 1}             # u3 has no end: the pass is not through
    assert units_left(stopped.notes, ["c", "never-ran"], ids) == {"c": 1, "never-ran": 3}
    finished, last = state_of(stopped.notes, "c")                        # and it goes on behind the unit it gave up
    again = Cell()
    again.graph, again.snapshots = list(stopped.graph), dict(stopped.snapshots)
    again.run(finished=finished, last=last, stop_on_error=True)
    assert [note["unit_id"] for note in again.notes if "outcome" in note] == ["u3"]
    assert units_left(stopped.notes + again.notes, ["c"], ids) == {}

