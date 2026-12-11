"""The status command (watch.py): what it reads from a pass's list of jobs, and when it raises an alert."""

import datetime
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import watch  # noqa: E402

UNITS = ["u1", "u2", "u3", "u4"]
AT = datetime.datetime(2026, 12, 12, 3, 0, tzinfo=datetime.timezone.utc)


def ts(minutes_ago: int) -> str:
    return (AT - datetime.timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%S.000Z")


def created(cell, unit, job, minutes_ago, attempt=1):
    return {"event": "job_created", "cell": cell, "unit_id": unit, "attempt": attempt, "job_id": job, "ts": ts(minutes_ago)}


def ended(cell, unit, job, minutes_ago, outcome="done", attempt=1, crash=None, error=None):
    entry = {"cell": cell, "unit_id": unit, "job_id": job, "attempt": attempt, "outcome": outcome, "ended_at": ts(minutes_ago),
             "unit_closed_at": ts(minutes_ago), "snapshot": {"file": f"{unit}-{attempt}", "graph_sha256": "x"}, "error_message": error}
    return {**entry, "crash": crash, "restore": {"verified": True, "snapshot": {"file": "r", "graph_sha256": "y"}}} if crash else entry


def test_a_cell_under_way():
    lines = [created("c", "u1", "j1", 50), ended("c", "u1", "j1", 45),
             created("c", "u2", "j2", 44), ended("c", "u2", "j2", 30, "void: crashed, run again", crash="the job ended as failed"),
             created("c", "u2", "j3", 29, 2), ended("c", "u2", "j3", 20, attempt=2),
             created("c", "u3", "j4", 19), created("other", "u1", "j9", 1)]
    view = watch.cell_view(lines, "c", UNITS, AT)
    assert (view["ended"], view["of"], view["given_up"], view["run_again"], view["crashes_last_hour"]) == (2, 4, 0, 1, 1)
    assert view["running"][0] == "u3" and view["silent_minutes"] == 19 and view["stopped"] is None
    assert watch.cell_alerts([view], "p", 3600, lane_runs=True) == []
    assert watch.cell_notes([view], "p") == ["p: 1 units crashed once and run again (c 1)"]


def test_a_cell_that_stopped_is_an_alert_until_it_goes_on():
    lines = [created("c", "u1", "j1", 30), ended("c", "u1", "j1", 28, "void: crashed, run again", crash="not_created"),
             created("c", "u1", "j2", 27, 2), ended("c", "u1", "j2", 25, "abandoned: crashed twice", attempt=2, crash="the job ended as failed",
                                                    error="The model `m` is not\nconfigured"),
             {"event": "cell_stopped", "cell": "c", "reason": "unit u1 crashed twice", "ts": ts(25)}]
    view = watch.cell_view(lines, "c", UNITS, AT)
    assert (view["ended"], view["given_up"], view["stopped"], view["running"]) == (1, 1, "unit u1 crashed twice", None)
    assert watch.cell_alerts([view], "p", 3600, lane_runs=True) == [                    # with how the last crashed run ended
        "c (p) has STOPPED with 3 units left: unit u1 crashed twice (its last crash: the job ended as failed; SRW: The model `m` is not configured)"]
    assert watch.cell_notes([view], "p")[0] == "p: 1 units given up after two crashes (c 1)"
    lines += [{"event": "resumed", "cell": "c"}, created("c", "u2", "j3", 2)]            # the pass was taken up again
    view = watch.cell_view(lines, "c", UNITS, AT)
    assert view["stopped"] is None and view["running"][0] == "u2" and watch.cell_alerts([view], "p", 3600, lane_runs=True) == []


def test_a_silent_cell_and_a_run_of_crashes_are_alerts():
    silent = watch.cell_view([created("c", "u1", "j1", 95)], "c", UNITS, AT)             # 20 + 60 + 10 minutes are allowed
    assert watch.cell_alerts([silent], "p", 3600, lane_runs=True) == ["c (p) has not moved for 95 minutes"]
    assert watch.cell_alerts([silent], "p", 3600, lane_runs=False) == []                # a lane that is stopped is its own alert
    assert watch.cell_alerts([watch.cell_view([created("c", "u1", "j1", 85)], "c", UNITS, AT)], "p", 3600, lane_runs=True) == []
    lines = []
    for number, cell in enumerate(("a", "b", "c")):
        lines += [created(cell, "u1", f"j{number}", 12), ended(cell, "u1", f"j{number}", 10, "void: crashed, run again", crash="the job ended as failed")]
    views = [watch.cell_view(lines, cell, UNITS, AT) for cell in ("a", "b", "c")]
    assert watch.cell_alerts(views, "p", 3600, lane_runs=True) == ["p: 3 runs of units crashed within the last hour"]


def test_a_pass_that_is_through_raises_nothing():
    lines = [line for number, unit in enumerate(UNITS) for line in (created("c", unit, f"j{number}", 500), ended("c", unit, f"j{number}", 400))]
    view = watch.cell_view(lines, "c", UNITS, AT)
    assert view["ended"] == 4 and watch.cell_alerts([view], "p", 3600, lane_runs=True) == [] and watch.cell_notes([view], "p") == []
