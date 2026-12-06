"""The thesis expert sends what the pilot sent, plus a persona of its own and without the to-do tools (version 2)."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import expert  # noqa: E402

# The persona: it names the work and nothing else (README, "The persona"). Not empty, because SRW puts in the
# default persona of the model's family when an expert's persona is empty.
PERSONA = "Your work is to store what source units state in a knowledge graph."

# The inline expert of the pilot (drive.py as of 24 November 2026), written out: no persona of its own,
# so SRW put in the default persona of the model's family.
FILE_TOOLS = ["read_file", "write_file", "edit_file", "list_files", "delete_file", "search_files",
              "file_exists", "move_file", "rename_file", "copy_file", "create_directory", "delete_directory"]
OFF = {name: [] for name in ("skills", "research", "browser_direct", "citation", "communication", "knowledge",
                             "memory", "delegation", "git", "graph", "sql", "mongodb", "repo", "email",
                             "evaluation", "orchestrator", "agent_catalog", "workflows", "webdav", "canvas",
                             "image_generation")}
PILOT = {"runtime": {"adapter": "srw/v1", "config": {
    "config_name": "worker_base",
    "config": {
        "display_name": "Graph builder",
        "tools": {**OFF, "workspace": FILE_TOOLS, "shell": ["run_command", "cancel_command", "shell_read"],
                  "core": ["next_phase_todos", "todo_complete", "todo_list", "request_replan", "job_complete"]},
        "instruction_files": [],
    },
    "prompts": {},
}}}


def test_same_as_the_pilot_but_for_the_persona_and_the_todo_tools():
    """Version 2 (6 December): besides the persona, the core tools are only the one that ends the job; the
    to-do tools are off, as the job has no phases (job file: "phases": false)."""
    inline, _ = expert.load()
    inline["runtime"]["config"]["prompts"].pop("persona")
    expected = json.loads(json.dumps(PILOT))
    expected["runtime"]["config"]["config"]["tools"]["core"] = ["job_complete"]
    assert inline == expected


def test_persona_is_the_thesis_sentence():
    inline, _ = expert.load()
    assert inline["runtime"]["config"]["prompts"]["persona"] == PERSONA


def test_persona_reaches_the_model_unchanged():
    # SRW deletes braces from a persona before it fences it (fence_persona), so a brace would make what
    # is sent differ from what the model reads.
    inline, _ = expert.load()
    text = inline["runtime"]["config"]["prompts"]["persona"]
    assert "{" not in text and "}" not in text


def test_hash_is_of_what_is_sent(tmp_path):
    inline, record = expert.load()
    assert record["sha256"] == expert.sha256(expert.canonical(inline))
    assert set(record["files"]) == {"graph-builder.json"}
    assert expert.load()[1] == record

    definition = json.loads((expert.HERE / "graph-builder.json").read_text(encoding="utf-8"))
    definition["inline"]["runtime"]["config"]["prompts"]["persona"] += "x"
    (tmp_path / "graph-builder.json").write_text(json.dumps(definition), encoding="utf-8")
    assert expert.load(tmp_path / "graph-builder.json")[1]["sha256"] != record["sha256"]

    # A prompt kept in a file of its own is read in and hashed as well.
    definition["inline"]["runtime"]["config"]["prompts"]["persona"] = {"file": "persona.txt"}
    (tmp_path / "graph-builder.json").write_text(json.dumps(definition), encoding="utf-8")
    (tmp_path / "persona.txt").write_text(PERSONA, encoding="utf-8")
    inline_from_file, record_from_file = expert.load(tmp_path / "graph-builder.json")
    assert inline_from_file == inline
    assert set(record_from_file["files"]) == {"graph-builder.json", "persona.txt"}
    assert record_from_file["sha256"] == record["sha256"]


def test_a_prompt_has_to_be_text_or_a_file(tmp_path):
    definition = json.loads((expert.HERE / "graph-builder.json").read_text(encoding="utf-8"))
    definition["inline"]["runtime"]["config"]["prompts"]["persona"] = {"path": "persona.txt"}
    (tmp_path / "graph-builder.json").write_text(json.dumps(definition), encoding="utf-8")
    with pytest.raises(ValueError):
        expert.load(tmp_path / "graph-builder.json")
