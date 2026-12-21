"""A named bundle runs beside the bundle without a name: no name, port or volume of one is the other's."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import pilot  # noqa: E402

IMAGE = "localhost/pilot-dbtool:test"


@pytest.fixture(autouse=True)
def without_a_name():
    yield
    pilot.use_bundle(None)


def bundle(monkeypatch, cells_file: str) -> dict:
    """What one cells file makes: the names of its containers, its volumes, its ports, its compose file."""
    monkeypatch.setenv("PILOT_CELLS", cells_file)
    monkeypatch.setenv("PILOT_BIND", "10.42.0.1")
    config = pilot.load_config("all")
    text = pilot.compose_text(config, IMAGE)
    return {"config": config, "text": text, "run": pilot.RUN, "project": pilot.PROJECT, "network": pilot.NETWORK,
            "containers": set(re.findall(r"container_name: (\S+)", text)),
            "volumes": {volume for cell in config["cells"] for volume in cell["volumes"]},
            "ports": {config["tool_port"]} | {cell["mcp_port"] for cell in config["cells"]}}


@pytest.mark.parametrize("named", ["cells.glm.json", "cells.glm-test.json"])
@pytest.mark.parametrize("unnamed", ["cells.main.json", "cells.json"])
def test_a_named_bundle_shares_nothing_with_the_one_without_a_name(monkeypatch, named, unnamed):
    one, other = bundle(monkeypatch, named), bundle(monkeypatch, unnamed)
    for what in ("containers", "volumes", "ports"):
        assert one[what] and not one[what] & other[what], what
    assert one["run"] != other["run"] and one["project"] != other["project"] and one["network"] != other["network"]
    assert one["run"].name == "run-glm" and other["run"].name == "run"


def test_neither_bundle_takes_the_other_ones_containers_for_its_own(monkeypatch):
    glm, main = bundle(monkeypatch, "cells.glm.json"), bundle(monkeypatch, "cells.main.json")

    class Listed:
        stdout = "\n".join(glm["containers"] | main["containers"])

    monkeypatch.setattr(pilot, "engine", lambda *args, **more: Listed)
    for cells_file, own in (("cells.glm.json", glm), ("cells.main.json", main)):
        bundle(monkeypatch, cells_file)
        assert set(pilot.existing_containers()) == own["containers"]
    # the script of the running bundle, before bundles had names, looked for this pattern
    assert not [name for name in glm["containers"]
                if name == "pilot-dbtool" or re.fullmatch(r"pilot-[a-z0-9-]+-(neo4j|fuseki|mcp)", name)]


def test_containers_started_from_another_folder_are_left_alone(monkeypatch):
    bundle(monkeypatch, "cells.main.json")

    class Answer:
        def __init__(self, stdout):
            self.stdout = stdout

    folder = {"is": "/somewhere/else/deploy/pilot/run"}
    monkeypatch.setattr(pilot, "engine", lambda *args, **more: Answer("pilot-dbtool" if args[0] == "ps" else folder["is"]))
    with pytest.raises(SystemExit, match="another checkout"):
        pilot.refuse_if_elsewhere()
    folder["is"] = str(pilot.RUN)
    pilot.refuse_if_elsewhere()


def test_the_cells_of_glm_are_those_of_the_other_anchor(monkeypatch):
    def schemas(cells_file, prefix):
        cells = json.loads((HERE / cells_file).read_text(encoding="utf-8"))["cells"]
        return [(cell["id"].removeprefix(prefix), cell["arm"], cell["realisation"], cell["replication"])
                for cell in cells if cell["id"].startswith(prefix)]
    assert schemas("cells.glm.json", "pilot-glm-") == schemas("cells.main.json", "pilot-gemma-")
    glm, main = (json.loads((HERE / name).read_text(encoding="utf-8")) for name in ("cells.glm.json", "cells.main.json"))
    differ = {key for key in set(glm) | set(main) if glm.get(key) != main.get(key)}
    assert differ == {"bundle", "tool_port", "about", "cells"}


@pytest.mark.parametrize("qwen", ["cells.qwen.json", "cells.qwen-test.json"])
@pytest.mark.parametrize("other", ["cells.main.json", "cells.json", "cells.glm.json", "cells.glm-test.json"])
def test_a_third_bundle_shares_nothing_with_the_two_others(monkeypatch, qwen, other):
    one, two = bundle(monkeypatch, qwen), bundle(monkeypatch, other)
    for what in ("containers", "volumes", "ports"):
        assert one[what] and not one[what] & two[what], what
    assert one["run"] != two["run"] and one["project"] != two["project"] and one["network"] != two["network"]
    assert one["run"].name == "run-qwen" and "fuseki" not in one["text"]         # property graph only


def test_each_of_three_bundles_finds_its_own_containers_only(monkeypatch):
    files = ("cells.qwen.json", "cells.glm.json", "cells.main.json")
    made = {name: bundle(monkeypatch, name) for name in files}

    class Listed:
        stdout = "\n".join(set().union(*(one["containers"] for one in made.values())))

    monkeypatch.setattr(pilot, "engine", lambda *args, **more: Listed)
    for name in files:
        bundle(monkeypatch, name)
        assert set(pilot.existing_containers()) == made[name]["containers"]
    assert len(made["cells.qwen.json"]["containers"]) == 25                      # a store and a wrapper per cell, and the tool


def test_the_cells_on_qwen_are_those_of_thesis_bs_other_model():
    def cells(cells_file, prefix):
        return [(cell["id"].removeprefix(prefix), cell["arm"], cell["realisation"], cell["replication"], cell.get("mode"))
                for cell in json.loads((HERE / cells_file).read_text(encoding="utf-8"))["cells"] if cell["id"].startswith(prefix)]
    assert cells("cells.qwen.json", "pilot-tb-a2-") == cells("cells.main.json", "pilot-tb-a1-") and len(cells("cells.qwen.json", "pilot-")) == 12
    qwen, main = (json.loads((HERE / name).read_text(encoding="utf-8")) for name in ("cells.qwen.json", "cells.main.json"))
    differ = {key for key in set(qwen) | set(main) if qwen.get(key) != main.get(key)}
    assert differ == {"bundle", "tool_port", "about", "cells"}
    test = json.loads((HERE / "cells.qwen-test.json").read_text(encoding="utf-8"))
    assert qwen["protected"] is True and "protected" not in test and test["bundle"] == qwen["bundle"] == "qwen"


def test_deleting_the_data_deletes_the_volumes_of_this_cells_file_only(monkeypatch, tmp_path):
    ours = bundle(monkeypatch, "cells.glm-test.json")
    (tmp_path / "run-glm" / "records").mkdir(parents=True)
    (tmp_path / "run-glm" / "compose.yml").write_text("", encoding="utf-8")
    for name in ("cells.glm-test.json", "cells.glm.json"):
        (tmp_path / name).write_text((HERE / name).read_text(encoding="utf-8"), encoding="utf-8")
    asked = []

    class Nothing:
        stdout, stderr, returncode = "", "", 0

    monkeypatch.setattr(pilot, "HERE", tmp_path)
    monkeypatch.setattr(pilot, "run", lambda command, **more: asked.append(command) or Nothing)
    pilot.stop(delete_data=True)
    assert not [command for command in asked if "-v" in command or "--volumes" in command]
    assert {command[-1] for command in asked if command[1:3] == ["volume", "rm"]} == ours["volumes"]

    monkeypatch.setenv("PILOT_CELLS", "cells.glm.json")                      # the cells that count
    monkeypatch.delenv("PILOT_ALLOW_PROTECTED", raising=False)
    with pytest.raises(SystemExit, match="protected"):
        pilot.stop(delete_data=True)
