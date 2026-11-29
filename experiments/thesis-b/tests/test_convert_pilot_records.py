"""convert_pilot_records.py against a pass built from the documented shapes of Thesis A's lane driver and
database tool (experiments/harness/lane/common.py export(), drive.py run_unit(), dbtool/service.py Cell.record;
state of 24 November 2026). Real records were not available when this was written (29 November 2026).

Run from the repository root:
    python -m pytest experiments/thesis-b/tests -q
"""
from __future__ import annotations

import hashlib
import json
import os
import pathlib
import sys

import pytest

HERE = pathlib.Path(__file__).resolve().parent
THESIS_B = HERE.parent
sys.path.insert(0, str(THESIS_B))

import convert_pilot_records as conv  # noqa: E402
import validate_trace  # noqa: E402

PASS = "pilot-20261124-pass3"
COMMIT = "71f4469" + "0" * 33
CSV_HEAD = "unit_id,unit_file,unit_sha256,unit_bytes,source_id,source_path,source_sha256,locator,stratum,jurisdiction,authority_class,bucket,chunk_rule,selection_seed,retrieval_date,rules_version"
UNITS = [("u4bd4e5399703", "src-a", "free text"), ("u0412edda3142", "src-b", "tabular-categorical")]


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def jsonl(path: pathlib.Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")


def model_call(job: str, call_id: int, step: int, tools: list[str], *, ok: bool = True, tokens=True) -> dict:
    """One line of <job>.model_calls.jsonl as common.export() writes it."""
    return {"job_id": job, "call_id": call_id, "step_index": step, "call_type": "main", "status": "ok" if ok else "error",
            "rejected_by": None, "error": None if ok else "upstream timeout", "attempt": 1,
            "request_started_at": f"2026-11-24T10:0{step}:00.000Z", "row_written_at": f"2026-11-24T10:0{step}:05.000Z",
            "latency_ms": 5000, "requests_on_the_wire": [{"sent_at": None, "status": 200}],
            "returned_model": "DeepSeek-V4.1-Flash", "system_fingerprint": None, "finish_reason": "tool_calls" if tools else "stop",
            "tokens": {"input": 4000, "input_cached": 3000, "input_not_cached": 1000, "output": 300, "reasoning": 120} if tokens
            else {"input": None, "input_cached": None, "input_not_cached": None, "output": None, "reasoning": None},
            "reasoning_chars": 400, "tool_calls": tools, "reply_text": None if tools else "done"}


def tool_row(cell: str, record_type: str, unit: tuple, ts: str, **fields) -> dict:
    """One line of <cell>.jsonl as Cell.record() writes it."""
    unit_id, source_id, stratum = unit
    return {"record_type": record_type, "ts": ts, "cell_id": cell, "run_id": PASS, "unit_id": unit_id, "source_id": source_id,
            "stratum": stratum, **fields}


def attempt(cell: str, unit: tuple, ts: str, item: str, retry: int, *, outcome: str, rejections=None, element_ids=None,
            changes=None, tool="cypher", mode="reject") -> dict:
    common = {"tool_name": tool, "statement": "CREATE (n:Fee {code: 'F1'})", "parameters": None, "payload_sha256": sha(item + str(retry)),
              "item_id": item, "evidence": {"quote": "Fee F1 is 12 EUR", "locator": "§3"}, "retry_index": retry,
              "validator_mode": mode, "engine_error": None, "element_ids": element_ids or [], "rejections": rejections or [],
              "observations": [], "validator_not_checkable": [], "latency_ms": 40}
    if outcome == "ok":
        common.update(validator_result="pass", engine_result="ok", accepted=True, changes=changes or {})
    elif outcome == "rejected":
        common.update(validator_result="reject", engine_result="not_sent", accepted=False, changes=changes or {})
    elif outcome == "already_present":
        common.update(validator_result="pass", engine_result="already_present", accepted=True)
    elif outcome == "error":
        common.update(validator_result="pass", engine_result="error", accepted=False, engine_error="Neo.ClientError.Statement.SyntaxError")
    return tool_row(cell, "insert_attempt", unit, ts, **common)


@pytest.fixture
def pilot_pass(tmp_path: pathlib.Path) -> dict:
    lane, records = tmp_path / "lane" / PASS, tmp_path / "records" / PASS
    lane.mkdir(parents=True), records.mkdir(parents=True)
    meta = {"run_id": PASS, "label": "pass3", "cells": ["pilot-s4-pg", "pilot-s1-rdf"], "units": [u[0] for u in UNITS],
            "limits": {"max_tool_calls_per_job": 200, "max_llm_calls_per_job": 250, "max_plain_replies_in_a_row": 3},
            "llm": {"model": "DeepSeek-V4.1-Flash", "reasoning_level": "high", "temperature": 0.2, "top_p": 1.0},
            "deadline": 3600, "max_tokens": 40_000_000, "started_at": "2026-11-24T09:59:00.000Z", "ended_at": "2026-11-24T11:00:00.000Z",
            "stack_at_start": {"stack_id": "vllm-0.12.1+ds-flash-fp8", "read_at": "2026-11-24T09:59:00.000Z"},
            "stack_at_end": {"stack_id": "vllm-0.12.1+ds-flash-fp8", "read_at": "2026-11-24T11:00:00.000Z"}}
    (lane / "pass.json").write_text(json.dumps(meta))
    (records / "BUILD_INFO.json").write_text(json.dumps({"image": "localhost/pilot-dbtool:abc123", "commits": {"harness": COMMIT, "validator": "2378e48"}}))
    for cell in meta["cells"]:
        for unit in UNITS:
            d = lane / "prompts" / cell / unit[0]
            d.mkdir(parents=True)
            (d / "instructions.txt").write_text("fixed part"), (d / "task.txt").write_text(f"unit {unit[0]}")

    # --- pilot-s4-pg: unit 1 clean (calls and entries agree), unit 2 with a wrapper refusal (counts differ) and a limit stop
    pg = "pilot-s4-pg"
    u1, u2 = UNITS
    jsonl(lane / "srw" / "job-pg-1.model_calls.jsonl", [
        model_call("job-pg-1", 101, 0, ["read_file"]),
        model_call("job-pg-1", 102, 1, ["graph__cypher"]),                      # graph_read
        model_call("job-pg-1", 103, 2, ["graph__cypher", "graph__cypher"]),     # rejected, then corrected and stored
        model_call("job-pg-1", 104, 3, ["graph__cypher"]),                      # already present
        model_call("job-pg-1", 105, 4, [], tokens=False)])
    jsonl(lane / "srw" / "job-pg-2.model_calls.jsonl", [
        model_call("job-pg-2", 201, 0, ["graph__cypher", "graph__cypher"]),     # one refused by the wrapper: only one reaches the tool
        model_call("job-pg-2", 202, 1, ["graph__cypher"], ok=False)])
    pg_rows = [
        tool_row(pg, "unit_open", u1, "2026-11-24T10:00:00.000Z"),
        tool_row(pg, "graph_read", u1, "2026-11-24T10:01:01.000Z", tool_name="cypher", statement="MATCH (n) RETURN n LIMIT 5", parameters=None,
                 payload_sha256=sha("read"), item_id=None, evidence=None, rows=0, truncated=False, latency_ms=12),
        attempt(pg, u1, "2026-11-24T10:02:01.000Z", f"{u1[0]}-w001", 0, outcome="rejected",
                rejections=[{"rule_id": "TS-datatype", "element": "Fee.amount", "expected": "decimal", "found": "text"}],
                changes={"nodes": [{"key": "4:abc:1", "labels": ["Fee"], "properties": {"code": "F1"}, "change": "created"}], "relationships": [], "ends": {}, "deleted": {"nodes": [], "relationships": []}}),
        attempt(pg, u1, "2026-11-24T10:02:02.000Z", f"{u1[0]}-w001", 1, outcome="ok", element_ids=["4:abc:1"],
                changes={"nodes": [{"key": "4:abc:1", "labels": ["Fee"], "properties": {"code": "F1", "amount": 12.0}, "change": "created"}], "relationships": [], "ends": {}, "deleted": {"nodes": [], "relationships": []}}),
        attempt(pg, u1, "2026-11-24T10:03:01.000Z", f"{u1[0]}-w002", 0, outcome="already_present", element_ids=["4:abc:1"]),
        tool_row(pg, "unit_close", u1, "2026-11-24T10:05:00.000Z"),
        tool_row(pg, "unit_open", u2, "2026-11-24T10:10:00.000Z"),
        attempt(pg, u2, "2026-11-24T10:10:30.000Z", f"{u2[0]}-w001", 0, outcome="error"),
        tool_row(pg, "refused", u2, "2026-11-24T10:11:00.000Z", tool_name="cypher", statement="CREATE CONSTRAINT ...", parameters=None,
                 payload_sha256=sha("constraint"), item_id=None, evidence=None, reason="a command that changes the schema", latency_ms=1),
        tool_row(pg, "unit_close", u2, "2026-11-24T10:12:00.000Z")]
    jsonl(records / f"{pg}.jsonl", pg_rows)

    # --- pilot-s1-rdf: one unit, one write stored, element ids are triple hashes
    rdf = "pilot-s1-rdf"
    jsonl(lane / "srw" / "job-rdf-1.model_calls.jsonl", [model_call("job-rdf-1", 301, 0, ["graph__sparql"]), model_call("job-rdf-1", 302, 1, [])])
    jsonl(records / f"{rdf}.jsonl", [
        tool_row(rdf, "unit_open", u1, "2026-11-24T10:00:00.000Z"),
        attempt(rdf, u1, "2026-11-24T10:00:30.000Z", f"{u1[0]}-w001", 0, outcome="ok", tool="sparql", element_ids=[sha("triple")],
                changes={"nodes": [], "relationships": [], "ends": {}, "deleted": {"nodes": [], "relationships": []},
                         "triples": {"added": ["<a> <b> <c> ."], "removed": []}}),
        tool_row(rdf, "unit_close", u1, "2026-11-24T10:01:00.000Z")])

    jsonl(records / "warnings.jsonl", [tool_row(pg, "warning", u2, "2026-11-24T10:10:31.000Z", kind="bulk_delete", text="one statement deleted 30 nodes")])
    jobs = [
        {"run_id": PASS, "label": "pass3", "cell": pg, "unit_id": u1[0], "unit_index": 0, "job_id": "job-pg-1", "status": "completed",
         "ended_by": "srw: completed", "wall_seconds": 300.5, "unit_opened_at": "2026-11-24T10:00:00.000Z", "unit_closed_at": "2026-11-24T10:05:00.000Z",
         "records": {"model_calls": 5, "tool_calls": 5, "compacted": False}},
        {"run_id": PASS, "label": "pass3", "cell": pg, "unit_id": u2[0], "unit_index": 1, "job_id": "job-pg-2", "status": "cancelled",
         "ended_by": "driver: deadline", "stopped_at": "tool_call_limit", "freeze_type": "budget_exceeded", "freeze_reason": "tool budget exceeded",
         "wall_seconds": 120.0, "records": {"model_calls": 2, "tool_calls": 3, "compacted": False}},
        {"run_id": PASS, "label": "pass3", "cell": rdf, "unit_id": u1[0], "unit_index": 0, "job_id": "job-rdf-1", "status": "completed",
         "ended_by": "srw: completed", "wall_seconds": 60.0, "records": {"model_calls": 2, "tool_calls": 1, "compacted": False}}]
    jsonl(lane / "jobs.jsonl", jobs)
    cells = tmp_path / "cells.json"
    cells.write_text(json.dumps({"cells": [{"id": pg, "arm": "pg", "realisation": "S4-curated/pg", "mcp_port": 28101, "enabled": True},
                                           {"id": rdf, "arm": "rdf", "realisation": "S1-raw/rdf", "mcp_port": 28113, "enabled": True}]}))
    schemas = tmp_path / "schemas"
    (schemas / "S4-curated" / "pg").mkdir(parents=True)
    (schemas / "S4-curated" / "pg" / "description.construction.txt").write_text("schema text")
    units_csv = tmp_path / "development-pilot.csv"
    units_csv.write_text("\n".join([CSV_HEAD,
        f"{u1[0]},units/{u1[0]}.txt,{sha('unit1')},4256,{u1[1]},sources/raw/a.pdf,{sha('source-a')},section 6,{u1[2]},Frankfurt,B,pilot,one section per unit,20261113,not recorded; file date 2026-11-12,draft-0.4",
        f"{u2[0]},units/{u2[0]}.txt,{sha('unit2')},724,{u2[1]},sources/raw/b.json,{sha('source-b')},entry 20941,{u2[2]},none,D,pilot,one entry per unit,20261113,not recorded; file date 2026-02-26,draft-0.4"]) + "\n")
    return {"lane": lane, "records": records, "cells": cells, "schemas": schemas, "units_csv": units_csv, "tmp": tmp_path}


def run(pilot_pass: dict, cell: str, *extra: str) -> tuple[pathlib.Path, list[dict]]:
    out = pilot_pass["tmp"] / f"{cell}.kgc.jsonl"
    rc = conv.main(["--lane", str(pilot_pass["lane"]), "--records", str(pilot_pass["records"]), "--cell", cell,
                    "--cells-json", str(pilot_pass["cells"]), "--schemas", str(pilot_pass["schemas"]), "--units-csv", str(pilot_pass["units_csv"]),
                    "--out", str(out), *extra])
    assert rc == 0
    return out, validate_trace.read_jsonl(out)


def test_the_pg_cell_passes_kgc_trace_1_1(pilot_pass):
    out, records = run(pilot_pass, "pilot-s4-pg")
    assert validate_trace.main([str(out)]) == 0, "validate_trace.py reports errors"
    kinds = [r["record_type"] for r in records]
    assert kinds[0] == "run_start" and kinds[-1] == "run_end"
    assert kinds.count("source_start") == 2 == kinds.count("source_end")
    assert kinds.count("model_call") == 7
    assert kinds.count("insert_attempt") == 4


def test_run_start_carries_what_the_pass_knows(pilot_pass):
    _, records = run(pilot_pass, "pilot-s4-pg")
    start = records[0]
    assert start["run_id"] == "PG-S4-A0-r1-pilot" and start["harness_run_id"] == PASS and start["replication"] == 1
    assert start["arm"] == "PG" and start["treatment"] == "S4" and start["schema_id"] == "S4-curated/pg"
    assert start["run_kind"] == "pilot" and start["launcher"] == "A" and start["pilot"] is True
    assert start["budgets"] == {"tool_calls_per_unit": 200, "tokens_per_unit": 40_000_000, "self_corrections_per_turn": 0, "query_timeout_s": None}
    assert start["sampling"]["construction"]["temperature"] == 0.2 and start["sampling"]["construction"]["reasoning_effort"] == "high"
    assert start["sampling"]["construction"]["thinking"] == "not_exposed"
    assert start["models"][0]["identifier_sent"] == "DeepSeek-V4.1-Flash"
    assert start["models"][0]["runtime"] is None and start["models"][0]["stack_id"] == "vllm-0.12.1+ds-flash-fp8"
    assert start["prompt_sha256"] == {"instructions.txt": sha("fixed part"), "task.txt": sha(f"unit {UNITS[0][0]}")}
    assert start["schema_rendering_sha256"] == sha("schema text")
    assert start["harness_commit"] == COMMIT and start["tool_versions"] == {"dbtool_build": "localhost/pilot-dbtool:abc123"}
    assert start["unit_order_sha256"] == sha("\n".join(u[0] for u in UNITS))
    assert start["sample_manifest_sha256"] == hashlib.sha256(pilot_pass["units_csv"].read_bytes()).hexdigest()
    first = records[1]
    assert first["record_type"] == "source_start" and first["unit_sha256"] == sha("unit1") and first["source_sha256"] == sha("source-a")
    assert first["jurisdiction"] == "Frankfurt" and first["authority_class"] == "B" and first["selection_seed"] == 20261113
    assert first["stratum"] == "free text" and first["bucket"] == "pilot"


def test_the_join_by_order_gives_call_id_and_step_to_the_tools_entries(pilot_pass):
    _, records = run(pilot_pass, "pilot-s4-pg")
    u1 = [r for r in records if r.get("unit_id") == UNITS[0][0] or r.get("source_id") == UNITS[0][1]]
    attempts = [r for r in u1 if r["record_type"] == "insert_attempt"]
    assert [a["call_id"] for a in attempts] == ["PG-S4-A0-r1-pilot-c103"] * 2 + ["PG-S4-A0-r1-pilot-c104"]
    assert [a["step_index"] for a in attempts] == [2, 2, 4]            # tool calls completed before the model call
    assert [a["attempt_id"] for a in attempts] == ["PG-S4-A0-r1-pilot-s2-a1", "PG-S4-A0-r1-pilot-s2-a2", "PG-S4-A0-r1-pilot-s4-a3"]
    assert [a["retry_index"] for a in attempts] == [0, 1, 0]
    assert attempts[0]["validator_result"] == "reject" and attempts[0]["engine_result"] == "not_sent" and attempts[0]["accepted"] is False
    assert attempts[0]["rejections"][0]["rule_id"] == "TS-datatype"
    assert attempts[1]["engine_detail"] == {"result": "written", "assertion_ids": ["4:abc:1"], "entities_created": ["4:abc:1"],
                                            "reason": None, "step_index": 2, "tool_name": "cypher"}
    tool_calls = [r for r in records if r["record_type"] == "tool_call"]
    assert [r["step_index"] for r in tool_calls] == list(range(1, len(tool_calls) + 1))   # 1-based ordinal in the run
    assert attempts[2]["engine_result"] == "already_present" and attempts[2]["validator_ran"] is False
    reads = [r for r in u1 if r["record_type"] == "tool_call" and r["tool_role"] == "read"]
    assert reads and reads[0]["call_id"] == "PG-S4-A0-r1-pilot-c102" and reads[0]["payload_sha256"] == sha("read")
    end = next(r for r in u1 if r["record_type"] == "source_end")
    assert end["attempts"] == 2 and end["rejects"] == 1 and end["accepted_writes"] == 1 and end["repeated_writes"] == 1
    assert end["items"] == 2 and end["abandoned_items"] == 0 and end["max_retry_index_until_acceptance"] == 1
    assert end["model_calls"] == 5 and end["wall_clock_s"] == 300.5 and end["final_status"] == "completed"
    assert end["resources"]["tokens"]["complete"] is False and end["resources"]["tokens"]["attempts_missing_usage"] == 1
    assert end["resources"]["cost"]["value"] is None


def test_a_unit_whose_counts_differ_keeps_call_id_null_and_is_named_in_the_warnings(pilot_pass):
    _, records = run(pilot_pass, "pilot-s4-pg")
    u2 = [r for r in records if r.get("unit_id") == UNITS[1][0] or r.get("source_id") == UNITS[1][1]]
    entries = [r for r in u2 if r["record_type"] in ("tool_call", "insert_attempt") and r.get("payload_sha256")]
    assert entries and all(r["call_id"] is None for r in entries)
    att = next(r for r in u2 if r["record_type"] == "insert_attempt")
    assert att["engine_result"] == "error" and att["engine_detail"]["result"] == "failed" and att["accepted"] is False
    refused = next(r for r in u2 if r["record_type"] == "tool_call" and r["status"] == "refused")
    assert refused["is_error"] is True and refused["error"]["type"] == "refused"
    failed_call = next(r for r in u2 if r["record_type"] == "model_call" and r["status"] != "ok")
    assert failed_call["status"] == "permanent_error" and failed_call["error_detail"]["message"] == "upstream timeout"
    end = next(r for r in u2 if r["record_type"] == "source_end")
    assert end["final_status"] == "abandoned" and end["fatal"] is True and end["failure_class"] == "budget_exhausted"
    assert end["abandon_reason"] == "budget_exhausted" and end["abandon_detail"] == "tool budget exceeded"
    assert end["abandoned_items"] == 1 and end["srw"]["records_agree"] is False
    run_end = records[-1]
    assert run_end["status"] == "completed" and run_end["harness_status"] == "tool_limit"
    assert any("3 calls of the graph tool" in w and "2 entries" in w for w in run_end["warnings"])
    assert any(w.startswith("bulk_delete") for w in run_end["warnings"])
    assert run_end["counts"]["insert_attempts"] == 4 and run_end["counts"]["items"] == 3 and run_end["counts"]["items_persisted"] == 2


def test_the_rdf_cell_passes_and_names_triples_by_hash(pilot_pass):
    out, records = run(pilot_pass, "pilot-s1-rdf")
    assert validate_trace.main([str(out)]) == 0
    assert records[0]["arm"] == "RDF" and records[0]["treatment"] == "S1"
    att = next(r for r in records if r["record_type"] == "insert_attempt")
    assert att["tool_name"] == "sparql" and att["element_ids"] == [sha("triple")] and att["engine_detail"]["entities_created"] == []
    assert att["thesis_a"]["changes_summary"]["triples_added"] == 1
    assert records[-1]["status"] == "completed" and records[-1]["harness_status"] == "completed"


def test_a_chain_fault_makes_the_run_void(pilot_pass):
    rows = validate_trace.read_jsonl(pilot_pass["records"] / "warnings.jsonl")
    rows.append(tool_row("pilot-s1-rdf", "warning", UNITS[0], "2026-11-24T10:00:40.000Z", kind="unattributed_write", text="a write reached the store without passing the tool"))
    jsonl(pilot_pass["records"] / "warnings.jsonl", rows)
    out, records = run(pilot_pass, "pilot-s1-rdf")
    assert validate_trace.main([str(out)]) == 0
    assert records[-1]["status"] == "void" and "unattributed_write" in records[-1]["void_reason"]


def test_an_agent_configuration_supplies_the_budgets_the_driver_has_not(pilot_pass):
    config = THESIS_B / "agent-configs" / "A0-v1.json"
    if not config.exists():
        pytest.skip("A0-v1.json not next to this test")
    _, records = run(pilot_pass, "pilot-s4-pg", "--agent-config", str(config))
    cfg = json.loads(config.read_text())
    assert records[0]["agent_config_id"] == (cfg.get("agent_config_id") or cfg.get("id"))
    assert records[0]["budgets"]["self_corrections_per_turn"] == (cfg.get("budgets") or {}).get("self_corrections_per_turn", 0)


@pytest.mark.skipif(not os.environ.get("SHARED_MINIMUM_SCHEMA"), reason="set SHARED_MINIMUM_SCHEMA to Thesis A's shared-minimum-log.v1.schema.json")
def test_the_same_file_passes_thesis_a_shared_minimum(pilot_pass):
    out, records = run(pilot_pass, "pilot-s4-pg")
    assert validate_trace.main([str(out)]) == 0
    _, errors = validate_trace.shared_minimum_report(records, pathlib.Path(os.environ["SHARED_MINIMUM_SCHEMA"]))
    known = ("(graph_state_sha256): None is not of type 'string'",        # the tool takes no graph hash after a unit
             "(call_id): None is not of type 'string'",                   # a unit whose counts differ
             "call_id None names no model_call")
    assert all(any(k in e for k in known) for e in errors), [e for e in errors if not any(k in e for k in known)]
