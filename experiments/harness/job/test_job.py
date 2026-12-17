"""The thesis job: the decided settings are in it, its slots are exactly the per-job values, the hash is stable."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import job  # noqa: E402

SLOTS = {"project_id", "graph_connector_id", "run_query_connector_id", "experiment", "unit_text", "fixed_text", "expert"}


def test_the_slots_are_the_values_that_change_from_job_to_job():
    definition, record = job.load()
    assert set(record["slots"]) == SLOTS
    assert job.slots(definition["driver"]) == set()


def test_the_decided_settings():
    body = job.load()[0]["body"]
    assert body["network_tier"] == "no-internet"                      # 4 November, confirmed 4 December 2026
    assert body["execution_lane"] == "stateless" and body["phases"] is False
    llm = body["config_override"]["llm"]
    assert (llm["temperature"], llm["top_p"], llm["reasoning_level"], llm["parallel_tool_calls"]) == (0.2, 1.0, "high", True)
    assert body["config_override"]["limits"]["max_tool_calls_per_job"] == 200     # 24 November 2026
    assert body["config_override"]["shell"]["sudo_action"] == "block"
    assert body["workspace"]["template"]["ref"]["name"] == "thesis-workspace"


def test_the_job_of_the_anchor_glm_differs_from_the_main_one_in_the_model_only():
    main, glm = job.load()[0], job.load(job.HERE / "anchor-glm-5.3-flash.json")[0]
    asked, wanted = glm["body"]["config_override"].pop("llm"), main["body"]["config_override"].pop("llm")
    assert glm == main
    assert asked == {**wanted, "model": "GLM-5.3-Flash-NVFP4", "max_output_tokens": 65536}


def test_fill_puts_any_json_value_in_a_slot_and_leaves_the_file_unchanged():
    definition, _ = job.load()
    values = {name: f"<{name}>" for name in SLOTS} | {"expert": {"runtime": {"adapter": "srw/v1"}}, "experiment": {"run_id": "r"}}
    body = job.fill(definition["body"], values)
    assert body["expert"] == {"inline": {"runtime": {"adapter": "srw/v1"}}}
    assert body["datasource_ids"] == ["<graph_connector_id>", "<run_query_connector_id>"]
    assert body["context"]["experiment"] == {"run_id": "r"} and "{{" not in json.dumps(body)
    assert definition["body"]["expert"] == {"inline": "{{expert}}"}


def test_fill_refuses_a_missing_and_an_unknown_value():
    definition, _ = job.load()
    values = {name: "x" for name in SLOTS}
    with pytest.raises(ValueError):
        job.fill(definition["body"], {k: v for k, v in values.items() if k != "unit_text"})
    with pytest.raises(ValueError):
        job.fill(definition["body"], values | {"model": "x"})


def test_a_text_that_only_contains_braces_is_no_slot():
    assert job.fill({"a": "see {{x}} here", "b": "{{x}}"}, {"x": 1}) == {"a": "see {{x}} here", "b": 1}


def test_the_hash_covers_body_and_driver_and_not_the_note(tmp_path):
    _, record = job.load()
    copy = tmp_path / "construction.json"
    definition = json.loads((job.HERE / "construction.json").read_text(encoding="utf-8"))
    definition["note"] = "another note"
    copy.write_text(json.dumps(definition), encoding="utf-8")
    assert job.load(copy)[1]["sha256"] == record["sha256"]
    definition["driver"]["deadline_seconds"] += 1
    copy.write_text(json.dumps(definition), encoding="utf-8")
    assert job.load(copy)[1]["sha256"] != record["sha256"]
    shutil.copy(job.HERE / "construction.json", copy)
    assert job.load(copy)[1] == record
