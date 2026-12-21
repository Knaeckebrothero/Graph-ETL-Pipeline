"""The lane runner: the plan files of the repository, the state of a pass, the order of the steps."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lanes  # noqa: E402

PILOT = lanes.PILOT


def cells_of(plan: dict) -> list[str]:
    return [cell for steps in plan["lanes"].values() for step in steps for entry in step for cell in entry["cells"]]


def test_the_main_plan_holds_every_cell_that_counts_once():
    plan = lanes.load_plan(PILOT / "lanes.main.json", foreign_jobs=False)
    counted = [cell["id"] for cell in json.loads((PILOT / "cells.main.json").read_text(encoding="utf-8"))["cells"]]
    assert sorted(cells_of(plan)) == sorted(counted) and len(counted) == 76
    rounds = [step[0] for step in plan["lanes"]["deepseek"][:3]]
    assert [entry["label"] for entry in rounds] == ["a0-r1", "a0-r2", "a0-r3"]
    for number, entry in enumerate(rounds, 1):
        assert len(entry["cells"]) == 8 and all(cell.startswith("pilot-a0-") and cell.endswith(f"-r{number}") for cell in entry["cells"])
        assert "job" not in entry and entry["units"] == "main"           # A0 runs on construction.json
    assert all(entry["units"] == "main" for steps in plan["lanes"].values() for step in steps for entry in step)
    assert max(sum(len(entry["cells"]) for entry in step) for steps in plan["lanes"].values() for step in steps) == 8


def test_the_rehearsal_runs_24_test_cells_and_takes_a_tag():
    plan = lanes.load_plan(PILOT / "lanes.test.json", tag="x1", foreign_jobs=False)
    assert len(cells_of(plan)) == 24 and not any("-a0-" in cell or "-tb-" in cell or "-gemma-" in cell for cell in cells_of(plan))
    assert [entry["label"] for entry in plan["lanes"]["api"][0]] == ["check-gpt-x1", "check-m4-x1"]


def test_the_glm_plan_goes_replication_by_replication():
    plan = lanes.load_plan(PILOT / "lanes.glm.json")
    counted = [cell["id"] for cell in json.loads((PILOT / "cells.glm.json").read_text(encoding="utf-8"))["cells"]]
    assert cells_of(plan) == counted and len(counted) == 24
    for number, step in enumerate(plan["lanes"]["glm"], 1):
        (entry,) = step
        assert entry["label"] == f"glm-r{number}" and len(entry["cells"]) == 8 and entry["units"] == "main"
        assert all(cell.endswith(f"-r{number}") for cell in entry["cells"])
    (check,), = lanes.load_plan(PILOT / "lanes.glm-test.json")["lanes"]["glm"]
    assert check["units"] == "dev5" and not set(check["cells"]) & set(counted)


def test_the_qwen_plan_goes_as_the_plan_of_thesis_bs_other_model():
    plan = lanes.load_plan(PILOT / "lanes.qwen.json", foreign_jobs=False)
    counted = [cell["id"] for cell in json.loads((PILOT / "cells.qwen.json").read_text(encoding="utf-8"))["cells"]]
    assert cells_of(plan) == counted and len(counted) == 12
    (first,), (second,) = plan["lanes"]["qwen"]
    assert (first["label"], len(first["cells"]), second["label"], len(second["cells"])) == ("tb-a2-r12", 8, "tb-a2-r3", 4)
    assert all(cell.endswith("-r3") for cell in second["cells"]) and not any(cell.endswith("-r3") for cell in first["cells"])
    gpt = lanes.load_plan(PILOT / "lanes.main-2.json", foreign_jobs=False)["lanes"]["api"]
    for ours, theirs in zip((first, second), (step[0] for step in gpt)):
        assert ours["units"] == theirs["units"] == "main" and ours["job"] == theirs["job"].replace("-a1.json", "-a2.json")
        assert ours["cells"] == [cell.replace("-tb-a1-", "-tb-a2-") for cell in theirs["cells"]]
    (check,), = lanes.load_plan(PILOT / "lanes.qwen-test.json", foreign_jobs=False)["lanes"]["qwen"]
    assert check["units"] == "dev5" and check["job"] == first["job"] and len(check["cells"]) == 4
    assert not set(check["cells"]) & set(counted)


def test_the_second_qwen_plan_runs_the_same_two_passes_side_by_side():
    (first,), (second,) = lanes.load_plan(PILOT / "lanes.qwen.json", foreign_jobs=False)["lanes"]["qwen"]
    plan = lanes.load_plan(PILOT / "lanes.qwen-2.json", foreign_jobs=False)
    assert plan["cells_file"] == "cells.qwen.json" and list(plan["lanes"]) == ["qwen"]
    (step,) = plan["lanes"]["qwen"]
    assert step == [first, second]            # same labels, cells, units and job file: the first pass is taken up again


def plan_file(tmp_path: Path, lanes_: dict) -> Path:
    path = tmp_path / "plan.json"
    path.write_text(json.dumps({"cells_file": "cells.json", "lanes": lanes_}), encoding="utf-8")
    return path


def test_a_plan_with_an_unknown_cell_or_a_cell_in_two_passes_is_refused(tmp_path):
    with pytest.raises(SystemExit, match="not an enabled cell"):
        lanes.load_plan(plan_file(tmp_path, {"a": [[{"label": "p", "cells": ["pilot-nowhere"]}]]}))
    with pytest.raises(SystemExit, match="in two passes"):
        lanes.load_plan(plan_file(tmp_path, {"a": [[{"label": "p", "cells": ["pilot-s4-pg"]}], [{"label": "q", "cells": ["pilot-s4-pg"]}]]}))
    with pytest.raises(SystemExit, match="no job file"):
        lanes.load_plan(plan_file(tmp_path, {"a": [[{"label": "p", "cells": ["pilot-s4-pg"], "job": "no-such-job.json"}]]}))


def test_the_state_of_a_pass(tmp_path):
    out, done = tmp_path / "lane", tmp_path / "lanes"
    out.mkdir(), done.mkdir()
    assert lanes.state_of("a0-r1", out, done) == ("new", None)
    (out / "pilot-a0-r1-20261212T080000Z").mkdir()                       # a folder without pass.json: the driver never got going
    (out / "pilot-a0-r1-extra-20261212T090000Z").mkdir()                 # another label that begins alike
    (out / "pilot-a0-r1-extra-20261212T090000Z" / "pass.json").write_text("{}")
    assert lanes.state_of("a0-r1", out, done) == ("new", None)
    for stamp in ("20261212T100000Z", "20261212T110000Z"):
        (out / f"pilot-a0-r1-{stamp}").mkdir()
        (out / f"pilot-a0-r1-{stamp}" / "pass.json").write_text("{}")
    assert lanes.state_of("a0-r1", out, done) == ("resume", "pilot-a0-r1-20261212T110000Z")
    (done / "a0-r1.done").write_text(json.dumps({"run_id": "pilot-a0-r1-20261212T110000Z"}))
    assert lanes.state_of("a0-r1", out, done) == ("done", "pilot-a0-r1-20261212T110000Z")


def test_the_command_of_a_pass():
    entry = {"label": "gemma-r1", "units": "main", "job": "anchor-gemma-4.json", "cells": ["c1", "c2"]}
    assert lanes.command(entry, "new", None)[2:] == ["--label", "gemma-r1", "--cells", "c1", "c2", "--units", "main", "--job", "anchor-gemma-4.json"]
    assert lanes.command(entry, "resume", "pilot-gemma-r1-20261212T110000Z")[2:] == ["--resume", "pilot-gemma-r1-20261212T110000Z", "--job", "anchor-gemma-4.json"]
    assert lanes.command({"label": "d", "units": ["u1", "u2"], "cells": ["c"]}, "new", None)[2:] == ["--label", "d", "--cells", "c", "--units", "u1", "u2"]


def test_a_plan_can_have_every_cell_stop_after_a_unit_it_gave_up(tmp_path):
    for name in ("lanes.main.json", "lanes.test.json"):                  # both plans of the repository ask for it
        plan = lanes.load_plan(PILOT / name, foreign_jobs=False)
        for entry in (entry for steps in plan["lanes"].values() for step in steps for entry in step):
            assert lanes.command(entry, "new", None)[-1] == "--stop-on-error"
            assert lanes.command(entry, "resume", "pilot-x-20261212T110000Z")[-1] == "--stop-on-error"
    path = tmp_path / "plan.json"
    path.write_text(json.dumps({"cells_file": "cells.json", "lanes": {"a": [[{"label": "p", "cells": ["pilot-s4-pg"]}]]}}), encoding="utf-8")
    assert "--stop-on-error" not in lanes.command(lanes.load_plan(path)["lanes"]["a"][0][0], "new", None)


FAKE_DRIVER = r"""
import json, pathlib, sys, time
out, log, fail = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), sys.argv[3].split(",")
args = sys.argv[4:]
label = args[args.index("--label") + 1] if "--label" in args else args[args.index("--resume") + 1].rsplit("-", 1)[0][len("pilot-"):]
folder = out / (args[args.index("--resume") + 1] if "--resume" in args else f"pilot-{label}-20261212T10000{len(list(out.glob('*')))}Z")
folder.mkdir(exist_ok=True); (folder / "pass.json").write_text("{}")
with log.open("a") as handle: handle.write(("resume " if "--resume" in args else "start ") + label + "\n")
sys.exit(3 if label in fail else 0)
"""


def run(tmp_path, monkeypatch, fail=""):
    out, done, log = tmp_path / "lane", tmp_path / "lanes", tmp_path / "log"
    out.mkdir(exist_ok=True)
    real = lanes.command
    monkeypatch.setattr(lanes, "command", lambda entry, state, run_id: [sys.executable, "-c", FAKE_DRIVER, str(out), str(log), fail] + real(entry, state, run_id)[2:])
    monkeypatch.setattr(lanes.time, "sleep", lambda seconds: None)
    plan = {"lanes": {"x": [[{"label": "one", "cells": ["c1"]}], [{"label": "two", "cells": ["c2"]}, {"label": "three", "cells": ["c3"]}], [{"label": "four", "cells": ["c4"]}]]}}
    code = lanes.run_lane(plan, "x", out, done)
    return code, log.read_text().split("\n")[:-1], sorted(path.stem for path in done.glob("*.done"))


def test_the_steps_run_in_order_and_a_pass_that_ended_is_not_run_again(tmp_path, monkeypatch):
    code, log, done = run(tmp_path, monkeypatch)
    assert code == 0 and log[0] == "start one" and sorted(log[1:3]) == ["start three", "start two"] and log[3] == "start four"
    assert done == ["four", "one", "three", "two"]
    code, log, done = run(tmp_path, monkeypatch)                         # the same command again: nothing is left to do
    assert code == 0 and len(log) == 4


def test_an_error_stops_the_lane_and_the_pass_goes_on_the_next_time(tmp_path, monkeypatch):
    code, log, done = run(tmp_path, monkeypatch, fail="two")
    assert code == 1 and "start four" not in log and done == ["one", "three"]      # the step's other pass ran to its end
    code, log, done = run(tmp_path, monkeypatch)
    assert code == 0 and log[-2:] == ["resume two", "start four"] and done == ["four", "one", "three", "two"]


def test_a_pass_whose_driver_says_a_cell_is_not_through_is_not_marked_done(tmp_path, monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "FAKE_DRIVER", FAKE_DRIVER.replace("sys.exit(3 if", "sys.exit(2 if"))
    code, log, done = run(tmp_path, monkeypatch, fail="one")             # drive.py ends with 2 when a cell stopped
    assert code == 1 and log == ["start one"] and done == []
    code, log, done = run(tmp_path, monkeypatch, fail="one")             # taken up again while the cause is still there
    assert code == 1 and log == ["start one", "resume one"] and done == []
