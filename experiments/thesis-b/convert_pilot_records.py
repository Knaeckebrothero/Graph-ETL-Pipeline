#!/usr/bin/env python3
"""Turn the records of one pass of Thesis A's lane driver into one kgc-trace/1.1 file per cell.

    python3 convert_pilot_records.py --lane deploy/pilot/run/lane/<run id> --records deploy/pilot/run/records/<run id> \
        --cell pilot-s4-pg [--cells-json deploy/pilot/cells.json] [--schemas schemas/treatments] \
        [--agent-config experiments/thesis-b/agent-configs/A0-v1.json] [--prompt-templates experiments/prompts] [--out <file.jsonl>]

Reads (state of the lane scripts of 8 December 2026, harness-db-tool 9de985f, experiments/harness/lane/):
  <lane>/pass.json                       run id, label, cells, units, limits, llm, stack id at start and end; since
                                         4 December the job file's record (job: name, version, sha256, slots, file
                                         hash; drive.py --job) and the expert's (expert: sha256), stops asked for
  <lane>/jobs.jsonl                      one line per run of a unit and cell: job id, status, attempt (2 for a unit run
                                         again after a crash), outcome, crash, snapshot, restore; since 6 December
                                         job_sha256, expert_sha256, run_record (digest, intact, bytes) or
                                         run_record_error, adopted_after_lost_answer, duplicates_cancelled; lines with
                                         "event" (job_created, job_stopped, resumed, cell_stopped, stopped) are not jobs
  <lane>/srw/<job>.model_calls.jsonl     one line per model call of SRW's audit store (common.export)
  <lane>/srw/<job>.agent_audit.jsonl     SRW's audit steps; a tool step "pre" carries the tool call's id and its full
                                         arguments, the "post" step the wrapper's answer (success false = refused)
  <lane>/srw/<job>.run-record.json       SRW's run record of the job, byte for byte (6 December); its digest is checked
                                         again here (source_end.srw.run_record.file_intact)
  <lane>/prompts/<cell>/<unit>/*         the prompt texts the driver sent (hashed into run_start.prompt_sha256)
  <records>/<cell>.jsonl                 the database tool's record of the cell (dbtool/service.py Cell.record); since
                                         28 November unit_open/unit_close carry unit_attempt, unit_close the graph's
                                         SHA-256 (graph_sha256) and snapshot file; snapshot and restore entries; since
                                         4 December every call says which way it came (via: connector = the tool call
                                         through the MCP wrapper, workspace = run_query from a script or the shell)
  <records>/warnings.jsonl               what a person should look at, all cells
  BUILD_INFO.json                        the tool image's commits and file hashes (tool.commit, validator.commit, image),
                                         next to the records, the lane, or up to three folders above either

  --units-csv experiments/sample/frozen/development-pilot.csv   the sample manifest (inputs-2026-11-13), for source_start
  --cells-json deploy/pilot/cells.json                          arm and realisation of the cell
  --prompt-templates experiments/prompts                        Thesis A's template texts (inputs-2026-11-13, draft 0.8 of
                                                                24 November): run_start.prompt_sha256 then carries the
                                                                construction templates and the arm's binding under his
                                                                keys and hash rule (prompts.py hashes), the driver's filled
                                                                prompt files under filled.<name>; prompt_version is the
                                                                template set id (A-frozen-v1)

Writes one JSON Lines file per cell in Thesis A's run id form, e.g. PG-S4-A0-r1-pilot (the pass id is harness_run_id):
run_start, then per run of a unit source_start, model_call, tool_call and insert_attempt records in time order,
source_end, and run_end; a run_resume record where the pass went on after an interruption. A unit that crashed and
was run again gives two source_start/source_end pairs: the first with abandon_reason "crashed" and srw.void true
(its writes were set back by the restore), the second with retried_from_snapshot true. graph_state_sha256 is the
tool's hash of the graph when the unit closed. The file is meant for validate_trace.py (kgc-trace/1.1 and, with
--shared-minimum, Thesis A's shared-minimum-log/1). Known gaps against the shared minimum: call_id of a unit whose
counts differ, and abandon_reason "crashed" or "unknown" (kgc-trace/1.1's additions; Thesis A's words are
budget_exhausted, crashed_twice and resumed_cell).

Joins. The tool's record knows no model call. SRW's audit (agent_audit.jsonl) holds every call of the cell's tool
(a tool call named *cypher or *sparql) with its full arguments and the wrapper's answer, in the order of the model
calls' tool_calls lists. The tool's payload_sha256 is recomputed from those arguments (service.py: the statement
alone, or the JSON of statement and parameters with sorted keys) and each tool entry of the unit's run (split at
unit_open, as check_records.py does since 28 November) is paired with the first unpaired audit call of the same
hash, one the wrapper answered as a success before one it answered as failed (the wrapper hands a tool error on as a
failure, so a failed call may still have a tool entry); the audit call's position gives the model call, so call_id
is set on every tool entry. A failed call that no tool entry matches never reached the tool (24 November: the
wrapper's argument check, a passage given as an object) and becomes a tool_call record with status
"refused_by_wrapper". Without an audit file the pairing falls back to order, and when the
counts then differ the run's tool entries keep call_id null and the run_end warnings say so. Nothing is estimated:
a value the records do not hold is null.

Verified on pass 2 of the pilot (pilot-pass2-all8-20261124T075615Z, 24 November 2026, eight cells, 96 jobs, tool
commit cc07f21 with validator 0.2.0): every tool entry of the 96 jobs is paired, the 14 wrapper refusals are the
only unpaired audit calls. That pass is before the 28 November shapes (no attempt, outcome, snapshot or graph hash),
which the test next to this file builds from the documented shapes.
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
                 units_csv: pathlib.Path | None = None, replication: int = 1, run_id: str | None = None,
                 prompt_templates: pathlib.Path | None = None):
        self.lane, self.records, self.cell_id = lane, records, cell_id
        self.prompt_templates = prompt_templates
        self.meta = read_json(lane / "pass.json")
        if not self.meta:
            sys.exit(f"{lane / 'pass.json'} is missing")
        self.pass_id: str = self.meta["run_id"]
        lines = [j for j in read_jsonl(lane / "jobs.jsonl") if j.get("cell") == cell_id]
        # one line per run of a unit; the lines with "event" are the driver's notes (a job created or stopped, a pass
        # that went on, a cell that stopped), kept apart
        self.jobs = sorted((j for j in lines if j.get("event") is None and j.get("unit_id")),
                           key=lambda j: (j.get("unit_index", 0), j.get("attempt") or 1))
        self.events = [j for j in lines if j.get("event") is not None]
        self.job_lines = lines
        self.cell = next((c for c in (read_json(cells_json, {}) or {}).get("cells", []) if c["id"] == cell_id), {}) if cells_json else {}
        # BUILD_INFO.json lies next to the records in the tool's run folder, or at the root of a pass handed over as an
        # archive (records/<run id>/ and lane/<run id>/ beside it)
        self.build_info = next((read_json(folder / "BUILD_INFO.json") for base in (records, lane)
                                for folder in [base, *list(base.resolve().parents)[:3]] if (folder / "BUILD_INFO.json").exists()), None)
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
        # the tool's record, split per unit at every unit_open into the runs of the unit (attempt 1, 2), as
        # check_records.py does; a run of a number that occurs twice (a pass that went on) is the last one
        self.tool_rows_by_run: dict[tuple[str, int], list[tuple[int, dict]]] = {}
        self.initial_snapshot: dict | None = None     # the tool's snapshot before the first unit of this pass (reason pass_start)
        self.restores: list[dict] = []                # restore entries of the tool, in order (no unit is open: run_id is null)
        pending_snapshot = None
        current_run: dict[str, int] = {}              # only unit_open and unit_close carry unit_attempt; the entries between belong to the open run
        for n, row in enumerate(read_jsonl(records / f"{cell_id}.jsonl"), 1):
            kind = row.get("record_type")
            if row.get("run_id") != self.pass_id:
                if kind == "snapshot" and row.get("reason") in ("pass_start", "resume"):
                    pending_snapshot = row
                elif kind == "restore":
                    self.restores.append(row)
                continue
            if self.initial_snapshot is None and pending_snapshot is not None:
                self.initial_snapshot = pending_snapshot
            if not row.get("unit_id"):
                continue
            if kind == "unit_open":
                current_run[row["unit_id"]] = int(row.get("unit_attempt") or 1)
                self.tool_rows_by_run[(row["unit_id"], current_run[row["unit_id"]])] = []
            key = (row["unit_id"], current_run.get(row["unit_id"], 1))
            self.tool_rows_by_run.setdefault(key, []).append((n, row))
        self.warnings = [w for w in read_jsonl(records / "warnings.jsonl")
                         if w.get("cell_id") == cell_id and w.get("run_id") in (None, self.pass_id)]
        self.out: list[dict] = []
        self.seq = 0
        self.last_graph_sha256 = None    # the hash of the graph after the last unit that counts (run_end.final_graph_state_sha256)
        self.attempt_n = 0
        self.tool_ordinal = 0            # tool_call.step_index: 1-based ordinal of the tool call in the run
        self.tool_calls_done = 0         # model_call.step_index: tool calls completed before this call

    # ------------------------------------------------------------------ helpers

    def emit(self, record_type: str, ts: str, source_id, raw_ids: list[str], derived: bool, **fields) -> dict:
        self.seq += 1
        if isinstance(ts, str) and ts.endswith("+00:00"):
            ts = ts[:-6] + "Z"                 # SRW writes +00:00, the tool and the shared minimum want Z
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
        if isinstance(info.get("tool"), dict):
            candidates.append(info["tool"].get("commit"))     # deploy/pilot BUILD_INFO.json: tool.commit, tool.branch, validator.commit
        commits = info.get("commits")
        if isinstance(commits, dict):
            candidates += [commits.get(key) for key in ("harness", "Graph-ETL-Pipeline-schema-treatments", "repo")]
        return next((c for c in candidates if isinstance(c, str) and re.fullmatch(r"[0-9a-f]{40}", c)), None)

    @staticmethod
    def error_text(error) -> str | None:
        """SRW writes a model call's error as text or as {"type", "message"}; kgc-trace wants text."""
        if error is None:
            return None
        if isinstance(error, dict):
            return ": ".join(str(error[k]) for k in ("type", "message") if error.get(k)) or json.dumps(error, ensure_ascii=False)
        return str(error)

    @staticmethod
    def payload_sha256(arguments: dict) -> str:
        """The tool's hash of a call (service.py Cell._tool): the statement alone, or the JSON of statement and
        parameters with sorted keys, when parameters were given."""
        statement, parameters = arguments.get("statement"), arguments.get("parameters")
        payload = (statement or "") if not parameters else json.dumps(
            {"statement": statement, "parameters": parameters}, sort_keys=True, ensure_ascii=False, default=str)
        return sha256_text(payload)

    def run_record_of(self, job: dict) -> dict | None:
        """What the driver recorded of SRW's run record of the job (6 December: digest, intact, bytes), checked once
        more against the saved file <lane>/srw/<job>.run-record.json when it is there: SHA-256 over the bytes between
        `"record":` and the last `,"texts":` must give the digest (SRW docs/reproducing-a-job.md; drive.py
        run_record_digest)."""
        recorded = job.get("run_record")
        if not isinstance(recorded, dict) and not job.get("job_id"):
            return None
        path = self.lane / "srw" / f"{job.get('job_id')}.run-record.json"
        result = dict(recorded) if isinstance(recorded, dict) else {}
        if path.exists():
            body = path.read_bytes()
            try:
                digest = json.loads(body)["digest"]
                record = body[body.index(b'"record":') + 9: body.rindex(b',"texts":')]
                result["file_digest"] = "sha256:" + hashlib.sha256(record).hexdigest()
                result["file_intact"] = result["file_digest"] == digest
                if not result["file_intact"] or (result.get("digest") and result["digest"] != digest):
                    self.notes.append(f"run record of {job.get('job_id')}: the saved file does not give its digest")
            except (ValueError, KeyError) as error:
                result["file_intact"] = False
                self.notes.append(f"run record of {job.get('job_id')}: not readable ({type(error).__name__})")
        elif isinstance(recorded, dict):
            result["file_intact"] = None
        return result or None

    def audit_graph_calls(self, job: dict) -> list[dict]:
        """The calls of the cell's tool in SRW's audit of the job, in order: hash of the arguments, the tool call's id,
        and whether the MCP wrapper refused the call (post step with success false: the call never reached the tool).
        Empty when the job has no audit file."""
        steps = read_jsonl(self.lane / "srw" / f"{job.get('job_id')}.agent_audit.jsonl") if job.get("job_id") else []
        post_by_pre = {s.get("pre_id"): s for s in steps if s.get("step_type") == "tool" and s.get("event_phase") == "post"}
        out = []
        for step in steps:
            tool = (step.get("payload") or {}).get("tool") or {}
            if step.get("step_type") != "tool" or step.get("event_phase") != "pre" or not str(tool.get("name") or "").endswith(GRAPH_TOOL):
                continue
            post = (post_by_pre.get(step.get("id")) or {}).get("payload", {}).get("tool") or {}
            arguments = tool.get("arguments_full") if isinstance(tool.get("arguments_full"), dict) else (tool.get("arguments") or {})
            out.append({"hash": self.payload_sha256(arguments), "tool_call_id": tool.get("call_id"), "name": tool.get("name"),
                        "refused": post.get("success") is False, "error": post.get("error_full") or post.get("error"),
                        "ts": step.get("timestamp"), "latency_ms": (post_by_pre.get(step.get("id")) or {}).get("latency_ms"),
                        "has_evidence": arguments.get("passage") is not None or arguments.get("locator") is not None})
        return out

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

    @staticmethod
    def template_canonical(text: str) -> str:
        """Thesis A's form of a template text before hashing (experiments/prompts/prompts.py, inputs-2026-11-13):
        LF line ends, no white space at the end of a line, no empty lines at the end, one line feed after the last."""
        lines = [line.rstrip() for line in text.replace("\r\n", "\n").replace("\r", "\n").split("\n")]
        while lines and not lines[-1]:
            lines.pop()
        return "\n".join(lines) + "\n"

    def template_hashes(self) -> dict:
        """The hashes of the construction templates under Thesis A's keys (`prompts.py hashes`): the fixed part, the
        task part and the binding of this cell's arm. Only with --prompt-templates (his experiments/prompts/)."""
        if not self.prompt_templates:
            return {}
        arm = (self.cell.get("arm") or self.cell_id.rsplit("-", 1)[-1]).lower()
        files = {"construction.system": self.prompt_templates / "templates" / "construction.system.txt",
                 "construction.user": self.prompt_templates / "templates" / "construction.user.txt",
                 f"binding.construction.{arm}": self.prompt_templates / "bindings" / f"construction.{arm}.txt"}
        out = {key: sha256_text(self.template_canonical(path.read_text(encoding="utf-8"))) for key, path in files.items() if path.exists()}
        for key, path in files.items():
            if not path.exists():
                self.notes.append(f"prompt_sha256 lacks {key}: {path} does not exist")
        return out

    def prompt_hashes(self) -> dict:
        """Template hashes under Thesis A's keys when the templates are given, and the hash of each prompt file the driver
        wrote for the first unit under `filled.<file name>` (those carry the schema description and the unit)."""
        out = self.template_hashes()
        if self.jobs:
            folder = self.lane / "prompts" / self.cell_id / self.jobs[0]["unit_id"]
            if folder.is_dir():
                prefix = "filled." if out else ""
                out.update({prefix + p.name: sha256_text(p.read_text(encoding="utf-8")) for p in sorted(folder.iterdir()) if p.is_file()})
        return out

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
        unit_ids = list(dict.fromkeys(j["unit_id"] for j in self.jobs))     # a unit run twice is one unit
        initial = (self.initial_snapshot or {}).get("graph_sha256")
        if self.initial_snapshot is None:
            self.notes.append("initial_graph_hash is null: no snapshot with reason pass_start before this pass in the tool's record "
                              "(the tool keeps snapshots only with a snapshot folder, 28 Nov)")
        self.emit("run_start", self.meta.get("started_at"), None, [f"pass.json:{self.pass_id}"] + ([f"{self.cell_id}.jsonl:snapshot:pass_start"] if initial else []), False,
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
                  prompt_version=((config.get("prompting") or {}).get("template_id") or "A-frozen-v1") if self.prompt_templates else None,
                  tools_hash=None, code={"git_commit": self.harness_commit(), "git_dirty": None},
                  initial_graph_hash=initial, pilot=True,
                  settings={"limits": limits, "llm": llm, "deadline_s": self.meta.get("deadline"), "cells_side_by_side": self.meta.get("cells"),
                            "stack_at_start": stack, "stack_at_end": self.meta.get("stack_at_end"), "build_info": self.build_info,
                            # since 4 December the pass runs one hashed job file and one expert (drive.py --job; job/README.md):
                            # name, version, sha256 over body and driver with the slots open, the slots, the file's hash
                            "label": self.meta.get("label"), "job": self.meta.get("job"), "expert": self.meta.get("expert"),
                            "stops": self.meta.get("stops")})

    # ------------------------------------------------------------------ one unit

    def unit(self, job: dict) -> dict:
        unit_id, source_id = job["unit_id"], None
        number = int(job.get("attempt") or 1)           # 2 for a unit run again after a crash (driver rule of 28 Nov)
        rows = self.tool_rows_by_run.get((unit_id, number), [])
        if not rows and number == 1:
            rows = self.tool_rows_by_run.get((unit_id, 0), [])
        opened = next((r for _, r in rows if r["record_type"] == "unit_open"), None)
        manifest = self.units.get(unit_id, {})
        stratum_given = (opened or {}).get("stratum") or job.get("stratum") or manifest.get("stratum")
        source_id = (opened or {}).get("source_id") or job.get("source_id") or manifest.get("source_id")
        seed = manifest.get("selection_seed")
        seed = int(seed) if isinstance(seed, str) and seed.isdigit() else (seed or None)
        self.emit("source_start", (opened or {}).get("ts") or job.get("unit_opened_at") or job.get("created_at") or self.meta.get("started_at"),
                  source_id, [f"{self.cell_id}.jsonl:unit_open:{unit_id}:a{number}"] + ([f"units.csv:{unit_id}"] if manifest else []), True,
                  unit_id=unit_id, order_index=job["unit_index"], unit_attempt=number,
                  unit_sha256=manifest.get("unit_sha256") or None, source_sha256=manifest.get("source_sha256") or None,
                  stratum=self.in_enum("stratum", stratum_given), stratum_as_given=stratum_given,
                  jurisdiction=manifest.get("jurisdiction") or None, authority_class=self.in_enum("authority_class", manifest.get("authority_class")),
                  bucket=self.in_enum("bucket", manifest.get("bucket") or "pilot"), bucket_as_given=manifest.get("bucket") or "pilot",
                  chunk_rule=manifest.get("chunk_rule") or None, selection_seed=seed, retrieval_date=manifest.get("retrieval_date") or None,
                  modality="text/plain", segments_total=None, locator=manifest.get("locator") or None)

        calls = read_jsonl(self.lane / "srw" / f"{job.get('job_id')}.model_calls.jsonl") if job.get("job_id") else []
        graph_calls = [(call, k) for call in calls for k, name in enumerate(call.get("tool_calls") or []) if name.endswith(GRAPH_TOOL)]
        entries = [(n, r) for n, r in rows if r["record_type"] in TOOL_ENTRIES]
        run_label = f"unit {unit_id}{f' (run {number})' if number > 1 else ''}"
        # the pairing of tool entries with model calls: through SRW's audit when it is there (hash of the arguments,
        # refused calls skipped), else by order when the counts agree
        audit = self.audit_graph_calls(job)
        entry_call: dict[int, dict] = {}
        refused_calls: list[tuple[int, dict]] = []     # (index among the graph calls, audit call): the wrapper refused, no tool entry
        if audit and len(audit) == len(graph_calls):
            paired: set[int] = set()
            for n, row in entries:
                # the first unpaired audit call of the same hash; one the wrapper answered as a success first, since a
                # call the wrapper failed may still have reached the tool (the wrapper hands a tool error on as failure)
                same = [i for i, a in enumerate(audit) if i not in paired and a["hash"] == row.get("payload_sha256")]
                i = next((i for i in same if not audit[i]["refused"]), same[0] if same else None)
                if i is None:
                    break
                paired.add(i)
                entry_call[n] = graph_calls[i][0]
            joined = len(entry_call) == len(entries)
            if joined:
                refused_calls = [(i, a) for i, a in enumerate(audit) if i not in paired and a["refused"]]
                unexplained = [a for i, a in enumerate(audit) if i not in paired and not a["refused"]]
                if unexplained:
                    self.notes.append(f"{run_label}: {len(unexplained)} call(s) of the graph tool in SRW's audit that the wrapper answered "
                                      f"but no tool entry matches ({', '.join(a['hash'][:12] for a in unexplained)})")
            else:
                self.notes.append(f"{run_label}: the tool's entry {self.cell_id}.jsonl:{entries[len(entry_call)][0]} matches no call in SRW's audit "
                                  f"by its payload hash; tool entries keep call_id null")
                entry_call = {}
        else:
            if audit:
                self.notes.append(f"{run_label}: {len(audit)} calls of the graph tool in SRW's audit, {len(graph_calls)} in the model calls' tool_calls; paired by order")
            joined = len(graph_calls) == len(entries)
            if not joined:
                self.notes.append(f"{run_label}: {len(graph_calls)} calls of the graph tool in the model's replies, "
                                  f"{len(entries)} entries in the tool's record; tool entries keep call_id null")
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
                latency_ms=call.get("latency_ms"), error=self.error_text(call.get("error")),
                operation_id=call_id, attempt_index=max(len(call.get("requests_on_the_wire") or []), 1),
                status="ok" if ok else "permanent_error", requested_model_id=(self.meta.get("llm") or {}).get("model", "unknown"),
                response_id=None, usage=None, usage_source="provider_reported" if tokens else "unavailable",
                tools_requested=list(call.get("tool_calls") or []), artifacts={"request": None, "response": None},
                error_detail={"type": str(call.get("rejected_by") or (call["error"].get("type") if isinstance(call["error"], dict) else None) or "error"),
                              "message": str(call["error"].get("message") or call["error"]) if isinstance(call["error"], dict) else str(call["error"])}
                if call.get("error") else None,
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

        for i, a in refused_calls:
            # the MCP wrapper refused the call before it reached the tool (24 Nov: a passage given as an object); the
            # tool's record has no entry, SRW's audit has the call and the wrapper's answer
            call = graph_calls[i][0]
            call_id = f"{self.run_id}-c{call['call_id']}"
            self.tool_ordinal += 1
            events.append((a["ts"] or call.get("row_written_at") or "", 2, dict(
                record_type="tool_call", raw=[f"agent_audit:{a['tool_call_id']}"], derived=False,
                operation_id=f"{call_id}-t{graph_calls[i][1]}", model_operation_id=call_id, call_id=call_id, step_index=self.tool_ordinal,
                tool_name=str(a["name"] or "").rsplit("__", 1)[-1] or "unknown", tool_role="other", status="refused_by_wrapper", is_error=True,
                duration_ms=a["latency_ms"], payload_sha256=a["hash"], artifacts={"arguments": None, "result": None},
                item_ids=[], error={"type": "refused_by_wrapper", "message": str(a["error"] or "the MCP wrapper did not pass the call on")},
                srw={"tool_call_id": a["tool_call_id"]})))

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
                item_ids=[row["item_id"]] if row.get("item_id") else [], error=error, rows=row.get("rows"),
                # which way the call came (service.py since 4 December): "connector" is the tool call through the MCP
                # wrapper, "workspace" is run_query from a script or the shell, "unmarked" a call without the header
                srw={"via": row.get("via")} if row.get("via") is not None else None)))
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
        outcome = job.get("outcome")                    # the driver's verdict since 28 Nov: done | abandoned: <limit> | void: crashed, run again | abandoned: crashed twice | crashed; ...
        crash = job.get("crash")                        # why the run counts as crashed (cell_loop.crash_of), else None
        void = isinstance(outcome, str) and outcome.startswith("void")
        if outcome is not None:
            # the driver's rule (cell_loop.py): a crash is a fault of the machinery (driver, job creation, deadline, a
            # tool fault, an unasked-for end); a unit the agent's own limits stopped is abandoned, not crashed
            if crash:
                by_budget, crashed = False, True
                abandon_reason = "crashed_twice" if "crashed twice" in outcome else "crashed"
            else:
                by_budget, crashed = outcome != "done", False
                abandon_reason = None if outcome == "done" else "budget_exhausted"
            completed = completed and not crash and outcome == "done"
            detail = outcome if crash else None if completed else (job.get("freeze_reason") or job.get("error_message") or outcome)
        else:
            # a pass before 28 Nov: the driver stops a unit at a limit or its deadline (both budgets); SRW fails it (a crash); or parks it (unknown)
            crashed = status in ("failed", "not_created", "driver_error")
            by_budget = stopped in ("tool_call_limit", "model_call_limit", "token_limit", "plain_reply_limit") or status == "cancelled"
            # abandon_reason in Thesis A's words (budget_exhausted | crashed_twice | resumed_cell); "crashed" and "unknown" are
            # kgc-trace/1.1's additions, asked of Thesis A; the driver's own words go to abandon_detail
            abandon_reason = None if completed else "budget_exhausted" if by_budget else "crashed" if crashed else "unknown"
            detail = None if completed else (job.get("freeze_reason") or job.get("error_message") or job.get("ended_by") or str(status))
        failure = "none" if completed else "budget_exhausted" if by_budget else "harness_error" if crashed else "unknown"
        harness_final = "completed" if completed else "fatal" if crashed else "abandoned" if by_budget else "unknown"
        closed = next((r for _, r in rows if r["record_type"] == "unit_close"), None)
        snapshot = job.get("snapshot") if isinstance(job.get("snapshot"), dict) else {}
        graph_sha256 = (closed or {}).get("graph_sha256") or snapshot.get("graph_sha256")
        if graph_sha256 and not re.fullmatch(r"[0-9a-f]{64}", str(graph_sha256)):
            graph_sha256 = None
        restore = job.get("restore") if isinstance(job.get("restore"), dict) else None
        if not void and graph_sha256:
            self.last_graph_sha256 = graph_sha256       # a voided run's hash is not a state the cell went on from
        elif restore and restore.get("verified") and isinstance(restore.get("snapshot"), dict):
            self.last_graph_sha256 = restore["snapshot"].get("graph_sha256") or self.last_graph_sha256
        if graph_sha256 is None and (closed or {}).get("snapshot") is None and self.initial_snapshot is None:
            pass                                        # a pass without snapshots: nothing to note per unit
        elif graph_sha256 is None:
            self.notes.append(f"unit {unit_id} run {number}: no graph hash when the unit closed ({((closed or {}).get('snapshot') or snapshot or {}).get('error') or 'unit_close without graph_sha256'})")
        wall_s = job.get("wall_seconds")
        self.emit("source_end", (closed or {}).get("ts") or job.get("unit_closed_at") or job.get("ended_at") or self.meta.get("ended_at") or self.meta.get("started_at"),
                  source_id, [f"{self.cell_id}.jsonl:unit_close:{unit_id}:a{number}", f"jobs.jsonl:{job.get('job_id')}"], True,
                  unit_id=unit_id, unit_attempt=number, final_status="completed" if completed else "abandoned", fatal=not completed,
                  abandon_reason=abandon_reason, abandon_detail=detail,
                  retried_from_snapshot=number > 1, attempts=len(counted),
                  rejects=sum(1 for a in counted if a.get("validator_result") == "reject"),
                  accepted_writes=sum(1 for a in counted if a.get("accepted")), repeated_writes=len(attempts) - len(counted),
                  model_calls=len(calls), wall_clock_s=wall_s, graph_state_sha256=graph_sha256, harness_final_status=harness_final,
                  abandoned_items=abandoned_items, items=len(per_item), max_retry_index_until_acceptance=max(until_accept) if until_accept else None,
                  resources=self.resources(round(wall_s * 1000) if wall_s is not None else None, calls), failure_class=failure,
                  srw={"job_id": job.get("job_id"), "status": status, "ended_by": job.get("ended_by"), "stopped_at": stopped,
                       "freeze_type": job.get("freeze_type"), "compacted": (job.get("records") or {}).get("compacted"),
                       "records_agree": joined, "tool_entries": len(entries), "graph_tool_calls_in_replies": len(graph_calls),
                       "outcome": outcome, "crash": crash, "void": void, "tool_fault": job.get("tool_fault"),
                       # the 6 December shapes: the hashes of the job file and the expert the job was sent with, SRW's run
                       # record of the job (digest, intact, bytes; checked again against the saved file), a job taken over
                       # after a lost creation answer, duplicates the driver cancelled
                       "job_sha256": job.get("job_sha256"), "expert_sha256": job.get("expert_sha256"),
                       "run_record": self.run_record_of(job), "run_record_error": job.get("run_record_error"),
                       "adopted_after_lost_answer": job.get("adopted_after_lost_answer"), "duplicates_cancelled": job.get("duplicates_cancelled"),
                       "snapshot_file": (closed or {}).get("snapshot") or snapshot.get("file"),
                       "restore": ({k: restore.get(k) for k in ("target", "target_sha256", "verified", "deleted", "created", "set_back")}
                                   if restore else None)})
        return {"calls": calls, "attempts": attempts, "items": per_item, "status": status, "stopped": stopped, "wall_s": wall_s,
                "unit_id": unit_id, "attempt": number, "void": void, "crash": crash, "completed": completed, "outcome": outcome,
                "tool_calls": sum(len(c.get("tool_calls") or []) for c in calls)}

    # ------------------------------------------------------------------ the driver's notes between units

    def resume(self, event: dict, done_before: list[str]) -> None:
        """A `resumed` line of jobs.jsonl: the pass went on after an interruption (drive.py --resume, 28 Nov). The
        snapshot resumed from is the cell's last; `restored` says whether the graph had moved on and was set back."""
        restored = event.get("restore") if isinstance(event.get("restore"), dict) else None
        snapshot_hash = (restored or {}).get("target_sha256") or event.get("graph_sha256")
        if not (isinstance(snapshot_hash, str) and re.fullmatch(r"[0-9a-f]{64}", snapshot_hash)):
            self.notes.append(f"resumed: no 64-hex snapshot hash on the driver's line ({event.get('last_snapshot')})")
            return
        remaining = [u for u in self.meta.get("units", []) if u not in done_before]
        self.emit("run_resume", event.get("ts") or self.meta.get("started_at"), None, [f"jobs.jsonl:resumed:{event.get('last_snapshot')}"], True,
                  snapshot_graph_state_sha256=snapshot_hash, resumed_before_unit_id=remaining[0] if remaining else (self.meta.get("units") or [""])[-1],
                  srw={"last_snapshot": event.get("last_snapshot"), "restored": bool(event.get("restored")),
                       "restore": ({k: restored.get(k) for k in ("target", "verified", "deleted", "created", "set_back")} if restored else None),
                       "resumed_at": [r.get("at") for r in (self.meta.get("resumed") or [])]})

    # ------------------------------------------------------------------ run_end

    def run_end(self, units: list[dict]):
        counting = [u for u in units if not u["void"]]          # a run set back by a restore is no part of the cell's state
        statuses = [u["status"] for u in counting]
        stopped = [u["stopped"] for u in counting]
        faults = [w for w in self.warnings if w.get("kind") in CHAIN_FAULTS]
        calls = [c for u in units for c in u["calls"]]          # resources: every call cost, voided or not
        attempts = [a for u in units for a in u["attempts"]]
        items = {k: v for u in counting for k, v in u["items"].items()}   # a plain dict: a defaultdict in a ChainMap answers [] for a key of another unit
        persisted = sum(1 for rows_ in items.values() if any(a.get("accepted") for a in rows_))
        crashes = [u for u in counting if u["crash"]]
        stopped_cell = [e for e in self.events if e.get("event") == "cell_stopped"]
        harness_status = ("completed" if counting and all(u["completed"] for u in counting) else
                          "agent_exception" if crashes or stopped_cell else
                          "tool_limit" if "tool_call_limit" in stopped else "step_limit" if "model_call_limit" in stopped else
                          "cancelled" if "cancelled" in statuses else "agent_exception" if any(s in ("failed", "not_created", "driver_error") for s in statuses) else "unknown")
        wall = sum(u["wall_s"] or 0 for u in units)
        warnings = [f"{w.get('kind')}: {w.get('text')}" for w in self.warnings]
        warnings += [f"cell_stopped: {e.get('reason')}" for e in stopped_cell]
        # the pass was asked to stop (Ctrl-C or systemctl stop, driver 040a88a of 8 December): no unit started after that,
        # the units under way ran to their end; --resume goes on from there. Not a crash of the cell.
        warnings += [f"stopped before unit {e.get('before_unit')} (attempt {e.get('attempt')}): the pass was asked to stop"
                     for e in self.events if e.get("event") == "stopped"]
        warnings += [f"unit {u['unit_id']} run {u['attempt']}: {u['outcome']} ({u['crash']})" for u in units if u["crash"]]
        warnings += self.notes
        void = bool(faults)
        resumes = sum(1 for r in self.out if r["record_type"] == "run_resume")
        units_done = {u["unit_id"] for u in counting if u["completed"]}
        self.emit("run_end", self.meta.get("ended_at") or self.meta.get("started_at"), None, [f"pass.json:{self.pass_id}", "warnings.jsonl"], True,
                  status="void" if void else "completed",
                  void_reason=("; ".join(sorted({w.get("kind") for w in faults})) + ": the chain between the tool and the store was broken") if void else None,
                  final_graph_state_sha256=self.last_graph_sha256, global_validator=None, export=None, resume_count=resumes, harness_status=harness_status,
                  final_graph_hash=self.last_graph_sha256, resources=self.resources(round(wall * 1000), calls),
                  counts={"model_operations": len(calls), "model_attempts": sum(max(len(c.get("requests_on_the_wire") or []), 1) for c in calls),
                          "tool_calls": sum(u["tool_calls"] for u in units), "insert_attempts": len(attempts),
                          "items": len(items), "items_persisted": persisted, "items_abandoned": len(items) - persisted,
                          "units": len({u["unit_id"] for u in units}), "units_completed": len(units_done),
                          "unit_runs": len(units), "unit_runs_voided": len(units) - len(counting), "units_crashed_twice": sum(1 for u in crashes if u["attempt"] == 2)},
                  failure_class="none" if harness_status == "completed" else "harness_error" if void or harness_status == "agent_exception" else
                  "budget_exhausted" if harness_status in ("tool_limit", "step_limit") else "cancelled" if harness_status == "cancelled" else "unknown",
                  error=None, warnings=warnings)

    def convert(self) -> list[dict]:
        if not self.jobs:
            sys.exit(f"no job of cell {self.cell_id} in {self.lane / 'jobs.jsonl'}")
        self.run_start()
        # jobs and the driver's notes in the order of the file: a `resumed` line stands between the runs before and after
        # the interruption; a job line is one run of a unit
        units: list[dict] = []
        done: list[str] = []
        for line in self.job_lines:
            if line.get("event") == "resumed":
                self.resume(line, done)
            elif line.get("event") is None and line.get("unit_id"):
                u = self.unit(line)
                units.append(u)
                if not u["void"]:
                    done.append(u["unit_id"])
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
    ap.add_argument("--prompt-templates", type=pathlib.Path, default=None,
                    help="Thesis A's experiments/prompts (templates/ and bindings/): run_start.prompt_sha256 then carries the template hashes under his keys")
    ap.add_argument("--replication", type=int, default=1, help="the r<n> of the run id; the pass does not number repetitions")
    ap.add_argument("--run-id", default=None, help="override the derived run id (PG-S4-A0-r1-pilot)")
    ap.add_argument("--schema", type=pathlib.Path, default=SCHEMA_PATH)
    ap.add_argument("--out", type=pathlib.Path, default=None, help="default: <lane>/<run id>.kgc.jsonl")
    args = ap.parse_args(argv)
    schema = json.loads(args.schema.read_text(encoding="utf-8"))
    conv = Converter(args.lane, args.records, args.cell, cells_json=args.cells_json, schemas=args.schemas,
                     agent_config=args.agent_config, schema=schema, units_csv=args.units_csv,
                     replication=args.replication, run_id=args.run_id, prompt_templates=args.prompt_templates)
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
