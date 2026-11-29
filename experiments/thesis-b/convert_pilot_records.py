#!/usr/bin/env python3
"""Turn the records of one pass of Thesis A's lane driver into one kgc-trace/1.1 file per cell.

    python3 convert_pilot_records.py --lane deploy/pilot/run/lane/<run id> --records deploy/pilot/run/records/<run id> \
        --cell pilot-s4-pg [--cells-json deploy/pilot/cells.json] [--schemas schemas/treatments] \
        [--agent-config experiments/thesis-b/agent-configs/A0-v1.json] [--out <file.jsonl>]

Reads (state of the lane scripts of 24 November 2026, experiments/harness/lane/):
  <lane>/pass.json                       run id, cells, units, limits, llm, stack id at start and end
  <lane>/jobs.jsonl                      one line per unit and cell: job id, status, wall seconds, records summary
  <lane>/srw/<job>.model_calls.jsonl     one line per model call of SRW's audit store (common.export)
  <lane>/prompts/<cell>/<unit>/*         the prompt texts the driver sent (hashed into run_start.prompt_sha256)
  <records>/<cell>.jsonl                 the database tool's record of the cell (dbtool/service.py Cell.record)
  <records>/warnings.jsonl               what a person should look at, all cells
  <records>/BUILD_INFO.json              the tool image's commits and file hashes, when present

  --units-csv experiments/sample/frozen/development-pilot.csv   the sample manifest (inputs-2026-11-13), for source_start
  --cells-json deploy/pilot/cells.json                          arm and realisation of the cell

Writes one JSON Lines file per cell in Thesis A's run id form, e.g. PG-S4-A0-r1-pilot (the pass id is harness_run_id):
run_start, then per unit source_start, model_call, tool_call and insert_attempt records in time order, source_end,
and run_end. The file is meant for validate_trace.py (kgc-trace/1.1 and, with --shared-minimum, Thesis A's
shared-minimum-log/1). Known gaps against the shared minimum: graph_state_sha256 (the tool takes no graph hash after a
unit), call_id of a unit whose counts differ, and abandon_reason "crashed" or "unknown" (kgc-trace/1.1's additions).

Joins. The tool's record knows no model call. A call of the cell's tool in a model reply (a tool call named
*cypher or *sparql) is matched to the tool's entries of the unit by order, as check_records.py counts them.
When the counts differ (the MCP wrapper refused a call before it reached the tool), the unit's tool entries
keep call_id null and the run_end warnings say so. Nothing is estimated: a value the records do not hold is null.

Not verified against real records yet (29 November 2026): the pilot's records are on Thesis A's machine. The
test next to this file builds a pass from the documented shapes.
"""
from __future__ import annotations

import argparse
import collections
import hashlib
import json
import pathlib
import re
import sys

HERE = pathlib.Path(__file__).parent
SCHEMA_PATH = HERE / "kgc-trace-v1.1.schema.json"
TRACE_FORMAT = "kgc-trace/1.1"
TOOL_ENTRIES = ("graph_read", "insert_attempt", "statement_error", "refused", "hook_missing")
GRAPH_TOOL = ("cypher", "sparql")
HARNESS = "srw+dbtool"
CHAIN_FAULTS = ("hook_missing", "unattributed_write", "checker_fault", "log_missing", "list_rebuilt")


def read_jsonl(path: pathlib.Path) -> list[dict]:
    if not path.exists():
        return []
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]


def read_json(path: pathlib.Path, default=None):
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else default


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def enums_of(schema: dict) -> dict[str, set]:
    defs = schema.get("$defs", {})
    return {name: set(defs[name]["enum"]) for name in ("stratum", "bucket", "authority_class") if name in defs and "enum" in defs[name]}


class Converter:
    def __init__(self, lane: pathlib.Path, records: pathlib.Path, cell_id: str, *, cells_json: pathlib.Path | None,
                 schemas: pathlib.Path | None, agent_config: pathlib.Path | None, schema: dict,
                 units_csv: pathlib.Path | None = None, replication: int = 1, run_id: str | None = None):
        self.lane, self.records, self.cell_id = lane, records, cell_id
        self.meta = read_json(lane / "pass.json")
        if not self.meta:
            sys.exit(f"{lane / 'pass.json'} is missing")
        self.pass_id: str = self.meta["run_id"]
        self.jobs = sorted((j for j in read_jsonl(lane / "jobs.jsonl") if j.get("cell") == cell_id), key=lambda j: j["unit_index"])
        self.cell = next((c for c in (read_json(cells_json, {}) or {}).get("cells", []) if c["id"] == cell_id), {}) if cells_json else {}
        self.build_info = read_json(records / "BUILD_INFO.json") or read_json(lane / "BUILD_INFO.json")
        self.agent_config = read_json(agent_config) if agent_config else None
        self.schemas = schemas
        self.enums = enums_of(schema)
        self.notes: list[str] = []
        self.replication = replication
        self.realisation = self.cell.get("realisation")
        treatment = re.match(r"(S[1-4])", self.realisation or "")
        self.treatment = treatment.group(1) if treatment else None
        self.arm = {"pg": "PG", "rdf": "RDF"}.get(self.cell.get("arm") or self.cell_id.rsplit("-", 1)[-1]) or "PG"
        config = self.agent_config or {}
        self.agent_config_id = config.get("agent_config_id") or config.get("id") or "A0-v1"
        # Thesis A's run id form: (PG|RDF)-S[1-4]-<config>-r<n>(-pilot|-probe<n>); the pass id goes to harness_run_id
        self.run_id = run_id or f"{self.arm}-{self.treatment or 'S0'}-{self.agent_config_id.split('-')[0]}-r{replication}-pilot"
        if run_id is None and self.treatment is None:
            self.notes.append("treatment unknown (no cells.json or realisation without S1..S4): run_id carries S0")
        if run_id is None:
            self.notes.append(f"run_id {self.run_id}: replication {replication} is the --replication argument, the pass does not number repetitions")
        # the sample manifest: unit_sha256, source_sha256, jurisdiction, authority class, bucket, chunk rule, seed, retrieval date
        self.units: dict[str, dict] = {}
        self.sample_manifest_sha256 = None
        if units_csv:
            import csv
            with units_csv.open(encoding="utf-8", newline="") as handle:
                self.units = {row["unit_id"]: row for row in csv.DictReader(handle)}
            self.sample_manifest_sha256 = hashlib.sha256(units_csv.read_bytes()).hexdigest()
        else:
            self.notes.append("no --units-csv: source_start carries no unit or source hash, jurisdiction, authority class or chunk rule")
        self.tool_rows = [r for r in read_jsonl(records / f"{cell_id}.jsonl") if r.get("run_id") == self.pass_id]
        self.tool_rows_by_unit: dict[str, list[tuple[int, dict]]] = collections.defaultdict(list)
        for n, row in enumerate(read_jsonl(records / f"{cell_id}.jsonl"), 1):
            if row.get("run_id") == self.pass_id and row.get("unit_id"):
                self.tool_rows_by_unit[row["unit_id"]].append((n, row))
        self.warnings = [w for w in read_jsonl(records / "warnings.jsonl")
                         if w.get("cell_id") == cell_id and w.get("run_id") in (None, self.pass_id)]
        self.out: list[dict] = []
        self.seq = 0
        self.attempt_n = 0
        self.tool_ordinal = 0            # tool_call.step_index: 1-based ordinal of the tool call in the run
        self.tool_calls_done = 0         # model_call.step_index: tool calls completed before this call

    # ------------------------------------------------------------------ helpers

    def emit(self, record_type: str, ts: str, source_id, raw_ids: list[str], derived: bool, **fields) -> dict:
        self.seq += 1
        record = {"trace_format": TRACE_FORMAT, "record_id": f"t{self.seq:06d}", "seq": self.seq, "record_type": record_type,
                  "run_id": self.run_id, "source_id": source_id, "ts": ts,
                  "origin": {"harness": HARNESS, "harness_version": self.harness_version(), "raw_format": "lane pass + dbtool record",
                             "raw_event_ids": raw_ids, "derived": derived}, **fields}
        self.out.append(record)
        return record

    def harness_version(self):
        info = self.build_info or {}
        for key in ("image", "image_tag", "tag", "hash"):
            if isinstance(info.get(key), str):
                return info[key]
        return None

    def harness_commit(self):
        """The 40-character commit of the harness checkout, when BUILD_INFO.json has one; a short hash is kept in settings only."""
        info = self.build_info or {}
        candidates = [info.get(key) for key in ("harness_commit", "commit", "git_commit")]
        commits = info.get("commits")
        if isinstance(commits, dict):
            candidates += [commits.get(key) for key in ("harness", "Graph-ETL-Pipeline-schema-treatments", "repo")]
        return next((c for c in candidates if isinstance(c, str) and re.fullmatch(r"[0-9a-f]{40}", c)), None)

    def in_enum(self, name: str, value):
        allowed = self.enums.get(name)
        return value if (value is not None and (allowed is None or value in allowed)) else None

    def requested(self) -> dict:
        llm = self.meta.get("llm") or {}
        return {"temperature": llm.get("temperature", "not_exposed"), "top_p": llm.get("top_p", "not_exposed"),
                "seed": "not_exposed", "thinking": "not_exposed", "reasoning_effort": llm.get("reasoning_level", "not_exposed"),
                "max_output_tokens": llm.get("max_output_tokens", "not_exposed"), "not_effective": []}

    @staticmethod
    def tokens_of(call: dict):
        t = call.get("tokens") or {}
        if t.get("input") is None or t.get("output") is None:
            return None
        return {"input": t["input"], "cached_input": t.get("input_cached"), "output": t["output"], "reasoning": t.get("reasoning")}

    @staticmethod
    def resources(wall_ms, calls: list[dict]) -> dict:
        known = collections.Counter()
        missing = 0
        for call in calls:
            t = Converter.tokens_of(call)
            if t is None:
                missing += 1
                continue
            for key in ("input", "cached_input", "output", "reasoning"):
                if t.get(key) is not None:
                    known[key] += t[key]
        return {"wall_clock_ms": wall_ms,
                "tokens": {"complete": missing == 0, "known": dict(known), "known_total": known["input"] + known["output"],
                           "attempts": len(calls), "attempts_missing_usage": missing,
                           "usage_sources": sorted({"provider_reported" if Converter.tokens_of(c) else "unavailable" for c in calls})},
                "cost": {"value": None, "complete": False, "currency": None, "price_table_id": None,
                         "reason": "self-hosted model, no list price (deviations.md D5)"}}

    # ------------------------------------------------------------------ run_start

    def prompt_hashes(self) -> dict:
        if not self.jobs:
            return {}
        folder = self.lane / "prompts" / self.cell_id / self.jobs[0]["unit_id"]
        if not folder.is_dir():
            return {}
        return {p.name: sha256_text(p.read_text(encoding="utf-8")) for p in sorted(folder.iterdir()) if p.is_file()}

    def schema_rendering_sha256(self):
        realisation = self.cell.get("realisation")
        if not (self.schemas and realisation):
            return None
        path = self.schemas / realisation / "description.construction.txt"
        return sha256_text(path.read_text(encoding="utf-8")) if path.exists() else None

    def run_start(self):
        llm = self.meta.get("llm") or {}
        limits = self.meta.get("limits") or {}
        realisation, arm, treatment = self.realisation, self.arm, self.treatment
        stack = self.meta.get("stack_at_start") or {}
        # runtime needs name, version and quantisation as strings; the stack id alone is kept beside it
        runtime = None
        name, version, quant = stack.get("runtime") or stack.get("server"), stack.get("version") or stack.get("stack_id"), stack.get("quantisation") or stack.get("dtype")
        if all(isinstance(x, str) for x in (name, version, quant)):
            runtime = {"name": name, "version": version, "quantisation": quant}
        elif stack.get("stack_id"):
            self.notes.append("models[0].runtime is null: the stack id names no runtime, version and quantisation apart; the id is in models[0].stack_id")
        config = self.agent_config or {}
        budgets = {"tool_calls_per_unit": limits.get("max_tool_calls_per_job"),
                   "tokens_per_unit": self.meta.get("max_tokens"),
                   "self_corrections_per_turn": (config.get("budgets") or {}).get("self_corrections_per_turn", 0),
                   "query_timeout_s": (config.get("budgets") or {}).get("query_timeout_s")}
        if not self.agent_config:
            self.notes.append("budgets.self_corrections_per_turn is 0: the lane driver has no correction cap and no agent configuration was given")
        unit_ids = [j["unit_id"] for j in self.jobs]
        self.emit("run_start", self.meta.get("started_at"), None, [f"pass.json:{self.pass_id}"], False,
                  log_schema="shared-minimum-log/1", schema_id=realisation or self.cell_id, schema_sha256=None,
                  arm=arm, treatment=treatment, agent_config_id=self.agent_config_id, replication=self.replication,
                  run_kind="pilot", launcher="A", launcher_name="lane driver (experiments/harness/lane/drive.py)",
                  sample_manifest_sha256=self.sample_manifest_sha256,
                  unit_order_sha256=sha256_text("\n".join(unit_ids)) if unit_ids else None,
                  harness_commit=self.harness_commit(), container_digests={}, tool_versions={"dbtool_build": self.harness_version()},
                  prompt_sha256=self.prompt_hashes(), schema_rendering_sha256=self.schema_rendering_sha256(),
                  models=[{"role": "population", "family": llm.get("model", "unknown"), "access_type": "open_weights_local",
                           "identifier_sent": llm.get("model", "unknown"), "served_version": None, "published_weights": None,
                           "tokenizer_sha256": None, "runtime": runtime, "stack_id": stack.get("stack_id")}],
                  sampling={"construction": self.requested()}, budgets=budgets,
                  harness_run_id=self.pass_id, cell_source="supplied",
                  model={"requested_model_id": llm.get("model", "unknown"), "provider": "srw-local-router", "provider_kind": "self-hosted", "protocol": None},
                  prompt_version=None, tools_hash=None, code={"git_commit": self.harness_commit(), "git_dirty": None},
                  initial_graph_hash=None, pilot=True,
                  settings={"limits": limits, "llm": llm, "deadline_s": self.meta.get("deadline"), "cells_side_by_side": self.meta.get("cells"),
                            "stack_at_start": stack, "stack_at_end": self.meta.get("stack_at_end"), "build_info": self.build_info})

    # ------------------------------------------------------------------ one unit

    def unit(self, job: dict) -> dict:
        unit_id, source_id = job["unit_id"], None
        rows = self.tool_rows_by_unit.get(unit_id, [])
        opened = next((r for _, r in rows if r["record_type"] == "unit_open"), None)
        manifest = self.units.get(unit_id, {})
        stratum_given = (opened or {}).get("stratum") or job.get("stratum") or manifest.get("stratum")
        source_id = (opened or {}).get("source_id") or job.get("source_id") or manifest.get("source_id")
        seed = manifest.get("selection_seed")
        seed = int(seed) if isinstance(seed, str) and seed.isdigit() else (seed or None)
        self.emit("source_start", (opened or {}).get("ts") or job.get("unit_opened_at") or job.get("created_at") or self.meta.get("started_at"),
                  source_id, [f"{self.cell_id}.jsonl:unit_open:{unit_id}"] + ([f"units.csv:{unit_id}"] if manifest else []), True,
                  unit_id=unit_id, order_index=job["unit_index"],
                  unit_sha256=manifest.get("unit_sha256") or None, source_sha256=manifest.get("source_sha256") or None,
                  stratum=self.in_enum("stratum", stratum_given), stratum_as_given=stratum_given,
                  jurisdiction=manifest.get("jurisdiction") or None, authority_class=self.in_enum("authority_class", manifest.get("authority_class")),
                  bucket=self.in_enum("bucket", manifest.get("bucket") or "pilot"), bucket_as_given=manifest.get("bucket") or "pilot",
                  chunk_rule=manifest.get("chunk_rule") or None, selection_seed=seed, retrieval_date=manifest.get("retrieval_date") or None,
                  modality="text/plain", segments_total=None, locator=manifest.get("locator") or None)

        calls = read_jsonl(self.lane / "srw" / f"{job.get('job_id')}.model_calls.jsonl") if job.get("job_id") else []
        graph_calls = [(call, k) for call in calls for k, name in enumerate(call.get("tool_calls") or []) if name.endswith(GRAPH_TOOL)]
        entries = [(n, r) for n, r in rows if r["record_type"] in TOOL_ENTRIES]
        joined = len(graph_calls) == len(entries)
        if not joined:
            self.notes.append(f"unit {unit_id}: {len(graph_calls)} calls of the graph tool in the model's replies, {len(entries)} entries in the tool's record; "
                              f"tool entries keep call_id null")
        entry_call = {n: graph_calls[i][0] for i, (n, _) in enumerate(entries)} if joined else {}

        events: list[tuple[str, int, dict]] = []     # (ts, order, record)
        call_step: dict[int, int] = {}
        for i, call in enumerate(calls):
            step = self.tool_calls_done                # tool calls completed before this call (kgc-trace/1.1)
            call_step[call["call_id"]] = step
            self.tool_calls_done += len(call.get("tool_calls") or [])
            call_id = f"{self.run_id}-c{call['call_id']}"
            tokens = self.tokens_of(call)
            ok = (call.get("status") or "ok") == "ok"
            events.append((call.get("request_started_at") or call.get("row_written_at") or "", 0, dict(
                record_type="model_call", raw=[f"llm_requests:{call['call_id']}"], derived=False,
                call_id=call_id, stage="construction", unit_id=unit_id, cq_id=None, pass_id=None, step_index=step,
                requested=self.requested(), returned_model=call.get("returned_model"), system_fingerprint=call.get("system_fingerprint"),
                tokens=tokens, finish_reason=str(call["finish_reason"]) if call.get("finish_reason") is not None else None,
                latency_ms=call.get("latency_ms"), error=call.get("error"),
                operation_id=call_id, attempt_index=max(len(call.get("requests_on_the_wire") or []), 1),
                status="ok" if ok else "permanent_error", requested_model_id=(self.meta.get("llm") or {}).get("model", "unknown"),
                response_id=None, usage=None, usage_source="provider_reported" if tokens else "unavailable",
                tools_requested=list(call.get("tool_calls") or []), artifacts={"request": None, "response": None},
                error_detail={"type": str(call.get("rejected_by") or "error"), "message": str(call["error"])} if call.get("error") else None,
                reasoning_chars=call.get("reasoning_chars"), srw_iteration=call.get("step_index"), call_type=call.get("call_type"))))
            for k, name in enumerate(call.get("tool_calls") or []):
                if name.endswith(GRAPH_TOOL):
                    continue                           # the graph tool's calls come from the tool's record below
                self.tool_ordinal += 1
                events.append((call.get("row_written_at") or call.get("request_started_at") or "", 1, dict(
                    record_type="tool_call", raw=[f"llm_requests:{call['call_id']}"], derived=False,
                    operation_id=f"{call_id}-t{k}", model_operation_id=call_id, call_id=call_id, step_index=self.tool_ordinal,
                    tool_name=name, tool_role="other", status="requested", is_error=False, duration_ms=None, payload_sha256=None,
                    artifacts={"arguments": None, "result": None}, item_ids=[], error=None)))

        for n, row in entries:
            call = entry_call.get(n)
            call_id = f"{self.run_id}-c{call['call_id']}" if call else None
            self.tool_ordinal += 1
            step = call_step[call["call_id"]] if call else self.tool_ordinal   # unjoined: the tool ordinal stands in
            kind = row["record_type"]
            raw = [f"{self.cell_id}.jsonl:{n}"]
            error = None
            if kind == "statement_error":
                error = {"type": str(row.get("engine_error_code") or "statement_error"), "message": str(row.get("engine_error"))}
            elif kind == "refused":
                error = {"type": "refused", "message": str(row.get("reason"))}
            elif kind == "hook_missing":
                error = {"type": "hook_missing", "message": "a write was committed without being checked"}
            events.append((row["ts"], 2, dict(
                record_type="tool_call", raw=raw, derived=False,
                operation_id=f"{self.run_id}-{self.cell_id}-l{n}", model_operation_id=call_id, call_id=call_id, step_index=self.tool_ordinal,
                tool_name=row.get("tool_name") or self.cell_id.rsplit("-", 1)[-1], tool_role="read" if kind == "graph_read" else "write",
                status=kind, is_error=kind in ("statement_error", "refused", "hook_missing"), duration_ms=row.get("latency_ms"),
                payload_sha256=row.get("payload_sha256"), artifacts={"arguments": None, "result": None},
                item_ids=[row["item_id"]] if row.get("item_id") else [], error=error, rows=row.get("rows"))))
            if kind != "insert_attempt":
                continue
            self.attempt_n += 1
            changes = row.get("changes") or {}
            created = [x["key"] for x in changes.get("nodes", []) if x.get("change") == "created"]
            engine = row.get("engine_result")
            events.append((row["ts"], 3, dict(
                record_type="insert_attempt", raw=raw, derived=False,
                attempt_id=f"{self.run_id}-s{step}-a{self.attempt_n}", call_id=call_id, item_id=row.get("item_id"), unit_id=unit_id,
                stratum=self.in_enum("stratum", row.get("stratum")), step_index=step, retry_index=row.get("retry_index", 0),
                tool_name=row.get("tool_name") or "unknown", payload_sha256=row.get("payload_sha256"),
                evidence=({"quote": row["evidence"].get("quote"), "locator": row["evidence"].get("locator")} if isinstance(row.get("evidence"), dict) else None),
                validator_mode=row.get("validator_mode", "reject"), validator_result=row.get("validator_result", "pass"),
                rejections=[{"rule_id": str(x.get("rule_id")), "element": str(x.get("element")), "expected": x.get("expected"), "found": x.get("found")}
                            for x in (row.get("rejections") or [])],
                engine_result=engine, engine_error=row.get("engine_error"), element_ids=list(row.get("element_ids") or []),
                accepted=bool(row.get("accepted")), latency_ms=row.get("latency_ms"), item_revision=row.get("retry_index", 0),
                modality="text/plain", validator_ran=engine in ("ok", "not_sent"),
                engine_detail={"result": {"ok": "written", "already_present": "duplicate", "not_sent": "refused", "error": "failed"}.get(engine, "unconfirmed"),
                               "assertion_ids": list(row.get("element_ids") or []), "entities_created": created,
                               "reason": row.get("engine_error"), "step_index": step, "tool_name": row.get("tool_name")},
                model_operation_id=call_id,
                thesis_a={"observations": row.get("observations"), "validator_not_checkable": row.get("validator_not_checkable"),
                          "changes_summary": {"nodes": len(changes.get("nodes", [])), "relationships": len(changes.get("relationships", [])),
                                              "triples_added": len((changes.get("triples") or {}).get("added", [])),
                                              "deleted": len(changes.get("deleted", {}).get("nodes", [])) + len(changes.get("deleted", {}).get("relationships", []))}})))

        for ts, _, fields in sorted(events, key=lambda e: (e[0], e[1])):
            record_type, raw, derived = fields.pop("record_type"), fields.pop("raw"), fields.pop("derived")
            self.emit(record_type, ts, source_id, raw, derived, **fields)

        attempts = [r for _, r in entries if r["record_type"] == "insert_attempt"]
        counted = [a for a in attempts if a.get("engine_result") != "already_present"]
        per_item: dict[str, list[dict]] = collections.defaultdict(list)
        for a in attempts:
            per_item[str(a.get("item_id"))].append(a)
        abandoned_items = sum(1 for rows_ in per_item.values() if not any(a.get("accepted") for a in rows_))
        until_accept = [next(a.get("retry_index", 0) for a in rows_ if a.get("accepted")) for rows_ in per_item.values() if any(a.get("accepted") for a in rows_)]
        status = job.get("status")
        completed = status == "completed"
        stopped = job.get("stopped_at")
        crashed = status in ("failed", "not_created")
        # the driver stops a unit at a limit or its deadline (both budgets); SRW fails it (a crash); or parks it (unknown)
        by_budget = stopped in ("tool_call_limit", "model_call_limit", "plain_reply_limit") or status == "cancelled"
        failure = "none" if completed else "budget_exhausted" if by_budget else "harness_error" if crashed else "unknown"
        harness_final = "completed" if completed else "fatal" if crashed else "abandoned" if by_budget else "unknown"
        # abandon_reason in Thesis A's words (budget_exhausted | crashed_twice | resumed_cell); "crashed" and "unknown" are
        # kgc-trace/1.1's additions, asked of Thesis A; the driver's own words go to abandon_detail
        abandon_reason = None if completed else "budget_exhausted" if by_budget else "crashed" if crashed else "unknown"
        closed = next((r for _, r in rows if r["record_type"] == "unit_close"), None)
        wall_s = job.get("wall_seconds")
        self.emit("source_end", (closed or {}).get("ts") or job.get("unit_closed_at") or job.get("ended_at") or self.meta.get("ended_at") or self.meta.get("started_at"),
                  source_id, [f"{self.cell_id}.jsonl:unit_close:{unit_id}", f"jobs.jsonl:{job.get('job_id')}"], True,
                  unit_id=unit_id, final_status="completed" if completed else "abandoned", fatal=not completed,
                  abandon_reason=abandon_reason,
                  abandon_detail=None if completed else (job.get("freeze_reason") or job.get("error_message") or job.get("ended_by") or str(status)),
                  retried_from_snapshot=False, attempts=len(counted),
                  rejects=sum(1 for a in counted if a.get("validator_result") == "reject"),
                  accepted_writes=sum(1 for a in counted if a.get("accepted")), repeated_writes=len(attempts) - len(counted),
                  model_calls=len(calls), wall_clock_s=wall_s, graph_state_sha256=None, harness_final_status=harness_final,
                  abandoned_items=abandoned_items, items=len(per_item), max_retry_index_until_acceptance=max(until_accept) if until_accept else None,
                  resources=self.resources(round(wall_s * 1000) if wall_s is not None else None, calls), failure_class=failure,
                  srw={"job_id": job.get("job_id"), "status": status, "ended_by": job.get("ended_by"), "stopped_at": stopped,
                       "freeze_type": job.get("freeze_type"), "compacted": (job.get("records") or {}).get("compacted"),
                       "records_agree": joined, "tool_entries": len(entries), "graph_tool_calls_in_replies": len(graph_calls)})
        return {"calls": calls, "attempts": attempts, "items": per_item, "status": status, "stopped": stopped, "wall_s": wall_s,
                "tool_calls": sum(len(c.get("tool_calls") or []) for c in calls)}

    # ------------------------------------------------------------------ run_end

    def run_end(self, units: list[dict]):
        statuses = [u["status"] for u in units]
        stopped = [u["stopped"] for u in units]
        faults = [w for w in self.warnings if w.get("kind") in CHAIN_FAULTS]
        calls = [c for u in units for c in u["calls"]]
        attempts = [a for u in units for a in u["attempts"]]
        items = collections.ChainMap(*[u["items"] for u in units]) if units else {}
        persisted = sum(1 for rows_ in items.values() if any(a.get("accepted") for a in rows_))
        harness_status = ("completed" if all(s == "completed" for s in statuses) else
                          "tool_limit" if "tool_call_limit" in stopped else "step_limit" if "model_call_limit" in stopped else
                          "cancelled" if "cancelled" in statuses else "agent_exception" if any(s in ("failed", "not_created") for s in statuses) else "unknown")
        wall = sum(u["wall_s"] or 0 for u in units)
        warnings = [f"{w.get('kind')}: {w.get('text')}" for w in self.warnings] + self.notes
        void = bool(faults)
        self.emit("run_end", self.meta.get("ended_at") or self.meta.get("started_at"), None, [f"pass.json:{self.pass_id}", "warnings.jsonl"], True,
                  status="void" if void else "completed",
                  void_reason=("; ".join(sorted({w.get("kind") for w in faults})) + ": the chain between the tool and the store was broken") if void else None,
                  final_graph_state_sha256=None, global_validator=None, export=None, resume_count=0, harness_status=harness_status,
                  final_graph_hash=None, resources=self.resources(round(wall * 1000), calls),
                  counts={"model_operations": len(calls), "model_attempts": sum(max(len(c.get("requests_on_the_wire") or []), 1) for c in calls),
                          "tool_calls": sum(u["tool_calls"] for u in units), "insert_attempts": len(attempts),
                          "items": len(items), "items_persisted": persisted, "items_abandoned": len(items) - persisted,
                          "units": len(units), "units_completed": statuses.count("completed")},
                  failure_class="none" if harness_status == "completed" else "harness_error" if void else
                  "budget_exhausted" if harness_status in ("tool_limit", "step_limit") else "cancelled" if harness_status == "cancelled" else "unknown",
                  error=None, warnings=warnings)

    def convert(self) -> list[dict]:
        if not self.jobs:
            sys.exit(f"no job of cell {self.cell_id} in {self.lane / 'jobs.jsonl'}")
        self.run_start()
        units = [self.unit(job) for job in self.jobs]
        self.run_end(units)
        return self.out


def main(argv: list[str]) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0], formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lane", type=pathlib.Path, required=True, help="deploy/pilot/run/lane/<run id>")
    ap.add_argument("--records", type=pathlib.Path, required=True, help="deploy/pilot/run/records/<run id>")
    ap.add_argument("--cell", required=True, help="cell id, e.g. pilot-s4-pg")
    ap.add_argument("--cells-json", type=pathlib.Path, default=None, help="deploy/pilot/cells.json (arm and realisation of the cell)")
    ap.add_argument("--schemas", type=pathlib.Path, default=None, help="schemas/treatments (hash of the schema text the prompt carried)")
    ap.add_argument("--agent-config", type=pathlib.Path, default=None, help="experiments/thesis-b/agent-configs/A*.json")
    ap.add_argument("--units-csv", type=pathlib.Path, default=None,
                    help="the sample manifest, experiments/sample/frozen/development-pilot.csv (unit and source hashes, jurisdiction, authority class, chunk rule, seed)")
    ap.add_argument("--replication", type=int, default=1, help="the r<n> of the run id; the pass does not number repetitions")
    ap.add_argument("--run-id", default=None, help="override the derived run id (PG-S4-A0-r1-pilot)")
    ap.add_argument("--schema", type=pathlib.Path, default=SCHEMA_PATH)
    ap.add_argument("--out", type=pathlib.Path, default=None, help="default: <lane>/<run id>.kgc.jsonl")
    args = ap.parse_args(argv)
    schema = json.loads(args.schema.read_text(encoding="utf-8"))
    conv = Converter(args.lane, args.records, args.cell, cells_json=args.cells_json, schemas=args.schemas,
                     agent_config=args.agent_config, schema=schema, units_csv=args.units_csv,
                     replication=args.replication, run_id=args.run_id)
    records = conv.convert()
    out = args.out or (args.lane / f"{conv.run_id}.kgc.jsonl")
    out.write_text("".join(json.dumps(r, ensure_ascii=False, default=str) + "\n" for r in records), encoding="utf-8")
    kinds = collections.Counter(r["record_type"] for r in records)
    print(f"{out}: {len(records)} records {dict(kinds)}")
    for note in conv.notes:
        print("  note: " + note)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
