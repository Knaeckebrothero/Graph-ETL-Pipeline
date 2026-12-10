"""convert_pilot_records.py against a pass built from the documented shapes of Thesis A's lane driver and
database tool (experiments/harness/lane/common.py export(), drive.py run_unit(), dbtool/service.py Cell.record).
The first fixture has the shapes of 24 November 2026 (the pilot's passes), the second those of 28 November
(harness-db-tool 09d3cc4: attempt, outcome, crash, snapshot and restore on jobs.jsonl and in the tool's record).
Written without real records (29 November 2026); the converter was then run on pass 2 of the pilot
(pilot-pass2-all8-20261124T075615Z, 2 December 2026), which has the first fixture's shapes plus SRW's agent_audit.jsonl,
and the audit pairing and the archive layout below follow what that pass showed.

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


def test_thesis_a_s_template_texts_are_hashed_under_his_keys_and_his_rule(pilot_pass):
    prompts = pilot_pass["tmp"] / "prompts"
    (prompts / "templates").mkdir(parents=True)
    (prompts / "bindings").mkdir()
    # CRLF, white space at line ends and empty lines at the end are not part of the hash (prompts.py canonical())
    (prompts / "templates" / "construction.system.txt").write_bytes(b"You populate a graph.  \r\n{{arm_binding}}\r\n\r\n\r\n")
    (prompts / "templates" / "construction.user.txt").write_text("SOURCE UNIT\n{{unit}}\n")
    (prompts / "bindings" / "construction.pg.txt").write_text("Neo4j 5.26, Cypher 5.")
    out, records = run(pilot_pass, "pilot-s4-pg", "--prompt-templates", str(prompts))
    assert validate_trace.main([str(out)]) == 0
    start = records[0]
    assert start["prompt_sha256"] == {"construction.system": sha("You populate a graph.\n{{arm_binding}}\n"),
                                      "construction.user": sha("SOURCE UNIT\n{{unit}}\n"),
                                      "binding.construction.pg": sha("Neo4j 5.26, Cypher 5.\n"),
                                      "filled.instructions.txt": sha("fixed part"), "filled.task.txt": sha(f"unit {UNITS[0][0]}")}
    assert start["prompt_version"] == "A-frozen-v1"
    # the RDF cell takes the RDF binding, and a missing file is a note, not a crash
    _, rdf = run(pilot_pass, "pilot-s1-rdf", "--prompt-templates", str(prompts))
    assert "binding.construction.rdf" not in rdf[0]["prompt_sha256"] and "construction.system" in rdf[0]["prompt_sha256"]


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


def audit_step(step_id: int, job: str, call_id: str, arguments: dict, *, success: bool, result: str | None = None,
               error: str | None = None, ts: str = "2026-11-24T10:10:29.500000+00:00") -> list[dict]:
    """A tool call in <job>.agent_audit.jsonl as SRW writes it: a "pre" step with the arguments, a "post" step with
    the wrapper's answer (success false and an error: the wrapper did not pass the call on)."""
    tool = {"name": "mcp__graph__cypher", "call_id": call_id, "arguments": arguments, "arguments_full": arguments, "error": None,
            "success": None, "result_preview": None, "result_size_bytes": None}
    pre = {"id": step_id, "job_id": job, "step_type": "tool", "node_name": "tools", "timestamp": ts, "event_phase": "pre", "pre_id": None,
           "payload": {"tool": tool, "started_at": ts}}
    post = {"id": step_id + 1, "job_id": job, "step_type": "tool", "node_name": "tools", "timestamp": ts, "event_phase": "post", "pre_id": step_id,
            "latency_ms": 21, "payload": {"tool": {"result": result if success else error, "success": success, "error": None if success else error,
                                                    "error_full": None if success else error, "result_preview": result}}}
    return [pre, post]


def with_srw_audit(pilot_pass: dict) -> None:
    """Give the second PG unit (one wrapper refusal, counts differ) SRW's audit of its job: the tool's hashes are then
    the hashes of the statements the audit holds, as the tool computes them (service.py)."""
    records = pilot_pass["records"] / "pilot-s4-pg.jsonl"
    rows = validate_trace.read_jsonl(records)
    for row in rows:
        if row["unit_id"] == UNITS[1][0] and row.get("statement"):
            row["payload_sha256"] = conv.Converter.payload_sha256({"statement": row["statement"], "parameters": row.get("parameters")})
    jsonl(records, rows)
    fee, constraint = {"statement": "CREATE (n:Fee {code: 'F1'})"}, {"statement": "CREATE CONSTRAINT ..."}
    jsonl(pilot_pass["lane"] / "srw" / "job-pg-2.agent_audit.jsonl", [
        *audit_step(10, "job-pg-2", "chatcmpl-tool-aaa", {**fee, "passage": {"name": "Fee F1"}}, success=False,
                    error="Error: MCP tool graph/cypher failed: 1 validation error for cypherArguments\npassage\n  Input should be a valid string"),
        *audit_step(12, "job-pg-2", "chatcmpl-tool-bbb", {**fee, "passage": "Fee F1 is 12 EUR"}, success=True,
                    result='{"status": "error", "id": "' + UNITS[1][0] + '-w001", "message": "Neo.ClientError.Statement.SyntaxError"}'),
        *audit_step(14, "job-pg-2", "chatcmpl-tool-ccc", constraint, success=True, ts="2026-11-24T10:10:59.000000+00:00",
                    result='{"status": "refused", "message": "Not passed on to the store: a command that changes the schema."}')])


def test_srw_audit_pairs_every_tool_entry_by_its_hash_and_names_the_wrapper_refusal(pilot_pass):
    with_srw_audit(pilot_pass)
    out, records = run(pilot_pass, "pilot-s4-pg")
    assert validate_trace.main([str(out)]) == 0
    u2 = [r for r in records if r.get("unit_id") == UNITS[1][0] or r.get("source_id") == UNITS[1][1]]
    att = next(r for r in u2 if r["record_type"] == "insert_attempt")
    assert att["call_id"] == "PG-S4-A0-r1-pilot-c201"              # the second graph call of model call 201: the first never reached the tool
    tool_refused = next(r for r in u2 if r["record_type"] == "tool_call" and r["status"] == "refused")
    assert tool_refused["call_id"] == "PG-S4-A0-r1-pilot-c202"
    wrapper = next(r for r in u2 if r["record_type"] == "tool_call" and r["status"] == "refused_by_wrapper")
    assert wrapper["call_id"] == "PG-S4-A0-r1-pilot-c201" and wrapper["is_error"] is True and wrapper["tool_name"] == "cypher"
    assert wrapper["error"]["type"] == "refused_by_wrapper" and "validation error" in wrapper["error"]["message"]
    assert wrapper["payload_sha256"] == att["payload_sha256"] and wrapper["srw"]["tool_call_id"] == "chatcmpl-tool-aaa"
    assert wrapper["ts"].endswith("Z") and "+00:00" not in wrapper["ts"]
    tool_calls = [r for r in u2 if r["record_type"] == "tool_call"]
    assert [r["status"] for r in tool_calls] == ["refused_by_wrapper", "insert_attempt", "refused"]
    end = next(r for r in u2 if r["record_type"] == "source_end")
    assert end["srw"]["records_agree"] is True and end["srw"]["graph_tool_calls_in_replies"] == 3 and end["srw"]["tool_entries"] == 2
    assert not any("calls of the graph tool" in w for w in records[-1]["warnings"])
    # the first unit has no audit file: paired by order as before
    u1_attempts = [r for r in records if r["record_type"] == "insert_attempt" and r.get("unit_id") == UNITS[0][0]]
    assert [a["call_id"] for a in u1_attempts] == ["PG-S4-A0-r1-pilot-c103"] * 2 + ["PG-S4-A0-r1-pilot-c104"]


def test_a_pass_handed_over_as_an_archive_keeps_build_info_at_its_root_and_srw_errors_become_text(pilot_pass):
    (pilot_pass["records"] / "BUILD_INFO.json").unlink()
    (pilot_pass["tmp"] / "BUILD_INFO.json").write_text(json.dumps(
        {"image": "localhost/pilot-dbtool:1fbdd40301c9", "staged": "2026-11-24T07:13:02Z",
         "tool": {"commit": COMMIT, "branch": "harness-db-tool", "uncommitted": []}, "validator": {"commit": "5d2c858" + "0" * 33, "uncommitted": []}}))
    calls = validate_trace.read_jsonl(pilot_pass["lane"] / "srw" / "job-pg-2.model_calls.jsonl")
    calls[1]["error"] = {"type": "OpenAIAPIError", "message": "Error code: 503 - No backend for this model could be reached"}
    calls[1]["request_started_at"] = "2026-11-24T10:11:00.000+00:00"
    jsonl(pilot_pass["lane"] / "srw" / "job-pg-2.model_calls.jsonl", calls)
    out, records = run(pilot_pass, "pilot-s4-pg")
    assert validate_trace.main([str(out)]) == 0
    assert records[0]["harness_commit"] == COMMIT and records[0]["tool_versions"] == {"dbtool_build": "localhost/pilot-dbtool:1fbdd40301c9"}
    failed = next(r for r in records if r["record_type"] == "model_call" and r["status"] != "ok")
    assert failed["error"] == "OpenAIAPIError: Error code: 503 - No backend for this model could be reached"
    assert failed["error_detail"] == {"type": "OpenAIAPIError", "message": "Error code: 503 - No backend for this model could be reached"}
    assert failed["ts"] == "2026-11-24T10:11:00.000Z"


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
    known = ("(graph_state_sha256): None is not of type 'string'",        # a pass before 28 Nov: no graph hash after a unit
             "(call_id): None is not of type 'string'",                   # a unit whose counts differ
             "call_id None names no model_call")
    assert all(any(k in e for k in known) for e in errors), [e for e in errors if not any(k in e for k in known)]


# ---------------------------------------------------------------------- the shapes of 28 November (harness-db-tool 09d3cc4)

HASH = {name: sha(name) for name in ("start", "u1-a1", "restore-1", "u1-a2", "u2")}
S3 = "pilot-s3-pg"


def snapshot_entry(number: int, reason: str, label: str, unit: tuple | None, attempt, ts: str) -> dict:
    """What Cell._snapshot writes to the index and, with fewer keys, to the record."""
    return {"number": number, "ts": ts, "cell_id": S3, "reason": reason, "run_id": PASS if unit else None,
            "unit_id": unit[0] if unit else None, "unit_attempt": attempt, "graph_sha256": HASH[label],
            "graph_size": {"nodes": number, "relationships": 0}, "file": f"{number:06d}-{label}.pg.jsonl.gz", "bytes": 100, "ms": 5}


@pytest.fixture
def pass_of_28_nov(pilot_pass: dict) -> dict:
    """A third cell added to the pass: the driver's rule for a crashed unit. Unit 1 crashes at the driver's deadline
    (run 1, set back by a restore, run again as attempt 2 and done); the pass is interrupted and goes on (resumed);
    unit 2 is done. Tool record, jobs.jsonl with its event lines, snapshot and restore entries as service.py,
    cell_loop.py and drive.py write them since 28 November."""
    lane, records = pilot_pass["lane"], pilot_pass["records"]
    u1, u2 = UNITS
    for unit in UNITS:
        d = lane / "prompts" / S3 / unit[0]
        d.mkdir(parents=True)
        (d / "instructions.txt").write_text("fixed part"), (d / "task.txt").write_text(f"unit {unit[0]}")
    jsonl(lane / "srw" / "job-s3-1a.model_calls.jsonl", [model_call("job-s3-1a", 401, 0, ["graph__cypher"])])
    jsonl(lane / "srw" / "job-s3-1b.model_calls.jsonl", [model_call("job-s3-1b", 411, 0, ["graph__cypher"]), model_call("job-s3-1b", 412, 1, [])])
    jsonl(lane / "srw" / "job-s3-2.model_calls.jsonl", [model_call("job-s3-2", 421, 0, ["graph__cypher"]), model_call("job-s3-2", 422, 1, [])])
    snap_keys = ("number", "reason", "graph_sha256", "graph_size", "file", "bytes", "ms")
    base = snapshot_entry(1, "pass_start", "start", None, None, "2026-11-28T09:00:00.000Z")
    s_a1 = snapshot_entry(2, "unit_close", "u1-a1", u1, 1, "2026-11-28T09:10:00.000Z")
    s_restore = snapshot_entry(3, "restore", "restore-1", None, None, "2026-11-28T09:10:10.000Z")
    s_a2 = snapshot_entry(4, "unit_close", "u1-a2", u1, 2, "2026-11-28T09:20:00.000Z")
    s_resume = snapshot_entry(5, "resume", "u1-a2", None, None, "2026-11-28T10:00:00.000Z")   # the graph had not moved on: same hash
    s_u2 = snapshot_entry(6, "unit_close", "u2", u2, 1, "2026-11-28T10:10:00.000Z")
    restore_entry = {"target": s_a1["file"].replace("u1-a1", "start").replace("000002", "000001"), "target_sha256": HASH["start"],
                     "sha256_before": HASH["u1-a1"], "snapshot": s_restore, "void": {"unit_id": u1[0], "attempt": 1, "reason": "the driver's deadline ran out"},
                     "ms": 900, "verified": True, "deleted": 1, "created": 0, "set_back": 0, "id_map": {}}

    def rec(kind: str, unit, ts: str, **fields) -> dict:
        row = {"record_type": kind, "ts": ts, "cell_id": S3, "run_id": PASS if unit else None,
               "unit_id": unit[0] if unit else None, "source_id": unit[1] if unit else None, "stratum": unit[2] if unit else None}
        row.update(fields)
        return row

    jsonl(records / f"{S3}.jsonl", [
        rec("snapshot", None, base["ts"], **{k: base[k] for k in snap_keys}),
        rec("unit_open", u1, "2026-11-28T09:01:00.000Z", unit_attempt=1),
        attempt(S3, u1, "2026-11-28T09:02:00.000Z", f"{u1[0]}-w001", 0, outcome="ok", element_ids=["4:s3:1"]),
        rec("unit_close", u1, s_a1["ts"], unit_attempt=1, fault=None, graph_sha256=HASH["u1-a1"], snapshot=s_a1["file"]),
        rec("snapshot", None, s_a1["ts"], **{k: s_a1[k] for k in snap_keys}),
        rec("snapshot", None, s_restore["ts"], **{k: s_restore[k] for k in snap_keys}),
        rec("restore", None, s_restore["ts"], **restore_entry),
        rec("unit_open", u1, "2026-11-28T09:11:00.000Z", unit_attempt=2),
        attempt(S3, u1, "2026-11-28T09:12:00.000Z", f"{u1[0]}-a2-w001", 0, outcome="ok", element_ids=["4:s3:2"]),
        rec("unit_close", u1, s_a2["ts"], unit_attempt=2, fault=None, graph_sha256=HASH["u1-a2"], snapshot=s_a2["file"]),
        rec("snapshot", None, s_a2["ts"], **{k: s_a2[k] for k in snap_keys}),
        rec("snapshot", None, s_resume["ts"], **{k: s_resume[k] for k in snap_keys}),
        rec("unit_open", u2, "2026-11-28T10:01:00.000Z", unit_attempt=1),
        attempt(S3, u2, "2026-11-28T10:02:00.000Z", f"{u2[0]}-w001", 0, outcome="ok", element_ids=["4:s3:3"]),
        rec("unit_close", u2, s_u2["ts"], unit_attempt=1, fault=None, graph_sha256=HASH["u2"], snapshot=s_u2["file"]),
        rec("snapshot", None, s_u2["ts"], **{k: s_u2[k] for k in snap_keys})])

    kept = ("verified", "target", "target_sha256", "sha256_before", "deleted", "created", "set_back", "ms", "snapshot")
    job = {"run_id": PASS, "label": "pass3", "cell": S3, "limits": {}, "llm": {}}
    lines = [
        {"event": "job_created", "cell": S3, "unit_id": u1[0], "attempt": 1, "job_id": "job-s3-1a", "ts": "2026-11-28T09:01:01.000Z"},
        {**job, "unit_id": u1[0], "unit_index": 0, "attempt": 1, "job_id": "job-s3-1a", "status": "cancelled", "ended_by": "driver: deadline",
         "stopped_at": "deadline", "wall_seconds": 3600.0, "unit_opened_at": "2026-11-28T09:01:00.000Z", "unit_closed_at": s_a1["ts"],
         "snapshot": s_a1, "tool_fault": None, "records": {"model_calls": 1, "tool_calls": 1, "compacted": False},
         "crash": "the driver's deadline ran out", "restore": {k: restore_entry.get(k) for k in kept}, "outcome": "void: crashed, run again"},
        {"event": "job_created", "cell": S3, "unit_id": u1[0], "attempt": 2, "job_id": "job-s3-1b", "ts": "2026-11-28T09:11:01.000Z"},
        {**job, "unit_id": u1[0], "unit_index": 0, "attempt": 2, "job_id": "job-s3-1b", "status": "completed", "ended_by": "srw: completed",
         "wall_seconds": 500.0, "unit_opened_at": "2026-11-28T09:11:00.000Z", "unit_closed_at": s_a2["ts"], "snapshot": s_a2, "tool_fault": None,
         "records": {"model_calls": 2, "tool_calls": 1, "compacted": False}, "outcome": "done"},
        {"event": "resumed", "cell": S3, "last_snapshot": s_a2["file"], "graph_sha256": HASH["u1-a2"], "restored": False, "ts": s_resume["ts"]},
        {"event": "job_created", "cell": S3, "unit_id": u2[0], "attempt": 1, "job_id": "job-s3-2", "ts": "2026-11-28T10:01:01.000Z"},
        {**job, "unit_id": u2[0], "unit_index": 1, "attempt": 1, "job_id": "job-s3-2", "status": "completed", "ended_by": "srw: completed",
         "wall_seconds": 400.0, "unit_opened_at": "2026-11-28T10:01:00.000Z", "unit_closed_at": s_u2["ts"], "snapshot": s_u2, "tool_fault": None,
         "records": {"model_calls": 2, "tool_calls": 1, "compacted": False}, "outcome": "done"}]
    existing = validate_trace.read_jsonl(lane / "jobs.jsonl")
    jsonl(lane / "jobs.jsonl", existing + lines)
    meta = json.loads((lane / "pass.json").read_text())
    meta["cells"].append(S3)
    meta["unit_set"] = ["pilot"]
    meta["resumed"] = [{"at": s_resume["ts"], "stack": {"stack_id": "vllm-0.12.1+ds-flash-fp8"}, "tool_health": {"status": "ok"}}]
    (lane / "pass.json").write_text(json.dumps(meta))
    cells = json.loads(pilot_pass["cells"].read_text())
    cells["cells"].append({"id": S3, "arm": "pg", "realisation": "S3-flat/pg", "mcp_port": 28102, "enabled": True})
    pilot_pass["cells"].write_text(json.dumps(cells))
    (pilot_pass["schemas"] / "S3-flat" / "pg").mkdir(parents=True)
    (pilot_pass["schemas"] / "S3-flat" / "pg" / "description.construction.txt").write_text("flat schema text")
    return pilot_pass


def test_a_crashed_unit_gives_a_voided_run_and_a_second_run_from_the_snapshot(pass_of_28_nov):
    out, records = run(pass_of_28_nov, S3)
    assert validate_trace.main([str(out)]) == 0, "validate_trace.py reports errors"
    u1 = UNITS[0][0]
    starts = [r for r in records if r["record_type"] == "source_start" and r["unit_id"] == u1]
    ends = [r for r in records if r["record_type"] == "source_end" and r["unit_id"] == u1]
    assert [s["unit_attempt"] for s in starts] == [1, 2] and len(ends) == 2
    first, second = ends
    assert first["final_status"] == "abandoned" and first["fatal"] is True and first["abandon_reason"] == "crashed"
    assert first["abandon_detail"] == "void: crashed, run again" and first["failure_class"] == "harness_error"
    assert first["harness_final_status"] == "fatal" and first["retried_from_snapshot"] is False
    assert first["graph_state_sha256"] == HASH["u1-a1"] and first["srw"]["void"] is True
    assert first["srw"]["crash"] == "the driver's deadline ran out" and first["srw"]["restore"]["verified"] is True
    assert first["srw"]["restore"]["target_sha256"] == HASH["start"]
    assert second["final_status"] == "completed" and second["abandon_reason"] is None and second["abandon_detail"] is None
    assert second["retried_from_snapshot"] is True and second["graph_state_sha256"] == HASH["u1-a2"] and second["srw"]["void"] is False
    # the writes of the two runs are told apart by the tool's item ids
    attempts = [r for r in records if r["record_type"] == "insert_attempt" and r["unit_id"] == u1]
    assert [a["item_id"] for a in attempts] == [f"{u1}-w001", f"{u1}-a2-w001"]
    assert [a["call_id"] for a in attempts] == ["PG-S3-A0-r1-pilot-c401", "PG-S3-A0-r1-pilot-c411"]   # each run joined to its own job


def test_the_pass_that_went_on_writes_run_resume_and_the_graph_hashes(pass_of_28_nov):
    _, records = run(pass_of_28_nov, S3)
    start, end = records[0], records[-1]
    assert start["initial_graph_hash"] == HASH["start"]
    resumes = [r for r in records if r["record_type"] == "run_resume"]
    assert len(resumes) == 1
    assert resumes[0]["snapshot_graph_state_sha256"] == HASH["u1-a2"] and resumes[0]["resumed_before_unit_id"] == UNITS[1][0]
    assert resumes[0]["srw"]["restored"] is False
    kinds = [r["record_type"] for r in records]
    assert kinds.index("run_resume") > kinds.index("source_end") and kinds.index("run_resume") < len(kinds) - 1
    assert end["resume_count"] == 1 and end["final_graph_state_sha256"] == HASH["u2"] == end["final_graph_hash"]
    assert end["harness_status"] == "completed" and end["failure_class"] == "none" and end["status"] == "completed"
    assert end["counts"]["units"] == 2 and end["counts"]["units_completed"] == 2
    assert end["counts"]["unit_runs"] == 3 and end["counts"]["unit_runs_voided"] == 1 and end["counts"]["units_crashed_twice"] == 0
    assert end["counts"]["items"] == 2 and end["counts"]["items_persisted"] == 2       # the voided run's item is not a state of the cell
    assert end["counts"]["insert_attempts"] == 3 and end["counts"]["model_operations"] == 5   # but its calls cost
    assert any(w.startswith(f"unit {UNITS[0][0]} run 1: void: crashed, run again") for w in end["warnings"])


def test_a_unit_that_crashed_twice_is_abandoned_in_thesis_a_words(pass_of_28_nov):
    lane = pass_of_28_nov["lane"]
    lines = validate_trace.read_jsonl(lane / "jobs.jsonl")
    first_run = next(l for l in lines if l.get("job_id") == "job-s3-1a" and l.get("event") is None)
    for line in lines:
        if line.get("cell") == S3 and line.get("job_id") == "job-s3-1b" and line.get("event") is None:
            line.update(status="failed", ended_by="srw: failed", error_message="pod evicted", crash="the job ended as failed",
                        outcome="abandoned: crashed twice", restore=first_run["restore"])
    jsonl(lane / "jobs.jsonl", lines)
    out, records = run(pass_of_28_nov, S3)
    assert validate_trace.main([str(out)]) == 0
    second = [r for r in records if r["record_type"] == "source_end" and r["unit_id"] == UNITS[0][0]][1]
    assert second["abandon_reason"] == "crashed_twice" and second["fatal"] is True and second["srw"]["void"] is False
    end = records[-1]
    assert end["harness_status"] == "agent_exception" and end["failure_class"] == "harness_error"
    assert end["counts"]["units_completed"] == 1 and end["counts"]["units_crashed_twice"] == 1
    assert end["final_graph_state_sha256"] == HASH["u2"]


@pytest.mark.skipif(not os.environ.get("SHARED_MINIMUM_SCHEMA"), reason="set SHARED_MINIMUM_SCHEMA to Thesis A's shared-minimum-log.v1.schema.json")
def test_with_the_graph_hash_the_only_shared_minimum_gaps_left_are_call_id_and_the_word_crashed(pass_of_28_nov):
    out, records = run(pass_of_28_nov, S3)
    assert validate_trace.main([str(out)]) == 0
    _, errors = validate_trace.shared_minimum_report(records, pathlib.Path(os.environ["SHARED_MINIMUM_SCHEMA"]))
    assert not any("graph_state_sha256" in e for e in errors), [e for e in errors if "graph_state_sha256" in e]
    known = ("abandon_reason", "run_resume", "unit_attempt")       # "crashed" is kgc-trace/1.1's word; run_resume carries an srw extension
    assert all(any(k in e for k in known) for e in errors), [e for e in errors if not any(k in e for k in known)]


# ---------------------------------------------------------------------------------------------------------------------
# the shapes of 4 to 8 December 2026 (harness-db-tool 9de985f): one hashed job file and expert per pass (drive.py --job),
# SRW's run record saved per job with its digest, the tool's record says which way a call came (via), the driver's
# "stopped" note when a pass was asked to stop, and a job that never started counts as crashed


def run_record_file(digest_of: str) -> bytes:
    """A run record as SRW 0.5.0 serves it: {"digest", "record", "texts"}, the digest SHA-256 over the record's bytes."""
    record = b'{"config":{"requested":{"llm":{"model":"gpt-6.2-sol"}}},"work":{"status":"completed"}}'
    digest = "sha256:" + hashlib.sha256(record).hexdigest()
    return b'{"digest":"' + digest.encode() + b'","record":' + record + b',"texts":{}}'


@pytest.fixture
def pass_of_8_dec(pass_of_28_nov: dict) -> dict:
    """The 28 November pass with the 8 December additions on the S3 cell: pass.json names the job file and the expert,
    every job line carries their hashes and the run record's digest, the run record of job-s3-2 is saved and intact,
    the tool's insert of unit 2 says via "connector", and the pass was asked to stop before a third unit."""
    lane, records = pass_of_28_nov["lane"], pass_of_28_nov["records"]
    meta = json.loads((lane / "pass.json").read_text())
    meta["job"] = {"name": "construction-job", "version": 1, "role": "construction", "sha256": sha("job"),
                   "slots": ["experiment", "expert", "fixed_text", "graph_connector_id", "project_id", "run_query_connector_id", "unit_text"],
                   "file": {"construction.json": sha("job-file")}}
    meta["expert"] = {"sha256": sha("expert"), "file": {"expert.json": sha("expert-file")}}
    meta["stops"] = [{"asked_at": "2026-11-28T10:12:00.000Z"}]
    (lane / "pass.json").write_text(json.dumps(meta))
    body = run_record_file("job-s3-2")
    (lane / "srw" / "job-s3-2.run-record.json").write_bytes(body)
    digest = json.loads(body)["digest"]
    lines = validate_trace.read_jsonl(lane / "jobs.jsonl")
    for line in lines:
        if line.get("cell") == S3 and line.get("event") is None:
            line.update(job_sha256=meta["job"]["sha256"], expert_sha256=meta["expert"]["sha256"])
            if line["job_id"] == "job-s3-2":
                line["run_record"] = {"digest": digest, "intact": True, "bytes": len(body)}
            else:
                line["run_record_error"] = "HTTPError: HTTP Error 503: Service Unavailable"
    lines.append({"event": "stopped", "cell": S3, "before_unit": "u3333333333333", "attempt": 1})
    jsonl(lane / "jobs.jsonl", lines)
    rows = validate_trace.read_jsonl(records / f"{S3}.jsonl")
    for row in rows:
        if row.get("record_type") == "insert_attempt" and row.get("unit_id") == UNITS[1][0]:
            row["via"] = "connector"
    jsonl(records / f"{S3}.jsonl", rows)
    return pass_of_28_nov


def test_the_pass_of_8_december_carries_job_expert_run_record_via_and_the_stop(pass_of_8_dec):
    out, rows = run(pass_of_8_dec, S3)
    assert validate_trace.main([str(out)]) == 0
    start = next(r for r in rows if r["record_type"] == "run_start")
    assert start["settings"]["job"]["sha256"] == sha("job") and start["settings"]["job"]["file"] == {"construction.json": sha("job-file")}
    assert start["settings"]["expert"]["sha256"] == sha("expert") and start["settings"]["stops"] == [{"asked_at": "2026-11-28T10:12:00.000Z"}]
    ends = {(r["unit_id"], r["srw"]["job_id"]): r for r in rows if r["record_type"] == "source_end"}
    u2 = ends[(UNITS[1][0], "job-s3-2")]
    assert u2["srw"]["job_sha256"] == sha("job") and u2["srw"]["expert_sha256"] == sha("expert")
    assert u2["srw"]["run_record"]["intact"] is True and u2["srw"]["run_record"]["file_intact"] is True
    assert u2["srw"]["run_record"]["file_digest"] == u2["srw"]["run_record"]["digest"]
    u1b = ends[(UNITS[0][0], "job-s3-1b")]
    assert u1b["srw"]["run_record"] is None and u1b["srw"]["run_record_error"].startswith("HTTPError")
    via = [r["srw"]["via"] for r in rows if r["record_type"] == "tool_call" and r.get("srw")]
    assert via == ["connector"]                      # the one tool entry of unit 2; the others carry no via and no srw block
    end = next(r for r in rows if r["record_type"] == "run_end")
    assert any(w.startswith("stopped before unit u3333333333333") for w in end["warnings"])
    assert end["harness_status"] == "completed"       # asked to stop is not a crash


def test_a_run_record_file_that_does_not_give_its_digest_is_named(pass_of_8_dec):
    lane = pass_of_8_dec["lane"]
    path = lane / "srw" / "job-s3-2.run-record.json"
    path.write_bytes(path.read_bytes().replace(b'"completed"', b'"tampered!"'))
    out, rows = run(pass_of_8_dec, S3)
    u2 = next(r for r in rows if r["record_type"] == "source_end" and r["srw"]["job_id"] == "job-s3-2")
    assert u2["srw"]["run_record"]["file_intact"] is False
    end = next(r for r in rows if r["record_type"] == "run_end")
    assert any("run record of job-s3-2: the saved file does not give its digest" in w for w in end["warnings"])


def test_a_job_that_never_started_is_a_crash_with_the_driver_s_words(pass_of_28_nov):
    """cell_loop.crash_of since 6 December: stopped_at "start_timeout" is "the job did not start"."""
    lane = pass_of_28_nov["lane"]
    lines = validate_trace.read_jsonl(lane / "jobs.jsonl")
    for line in lines:
        if line.get("job_id") == "job-s3-1a":
            line.update(stopped_at="start_timeout", ended_by="driver: start timeout", crash="the job did not start")
    jsonl(lane / "jobs.jsonl", lines)
    out, rows = run(pass_of_28_nov, S3)
    first = next(r for r in rows if r["record_type"] == "source_end" and r["srw"]["job_id"] == "job-s3-1a")
    assert first["abandon_reason"] == "crashed" and first["srw"]["crash"] == "the job did not start" and first["srw"]["void"] is True
