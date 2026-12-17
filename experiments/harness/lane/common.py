"""Shared by the lane scripts: paths, keys, the SRW API, the database tool's control calls, SRW's records.

State of 6 December 2026: SRW 0.5.0 on the university server, one token for every cell, SRW's records
read through its API, the database tool at the address the bundle printed. Written first (pilot, 24
November) against the local k3d cluster; the place marked K3D (the self-signed certificate) also holds there.
"""

from __future__ import annotations

import csv
import datetime
import gzip
import hashlib
import json
import os
import ssl
import subprocess
import urllib.error
import urllib.request
from pathlib import Path

LANE = Path(__file__).resolve().parent
HARNESS_REPO = LANE.parents[2]                       # Graph-ETL-Pipeline-schema-treatments
MAIN_REPO = HARNESS_REPO.parent / "Graph-ETL-Pipeline"
PILOT = HARNESS_REPO / "deploy/pilot"
# Which cells: deploy/pilot/cells.json, or another file of that folder named in PILOT_CELLS
# (cells.main.json for the main run). The bundle (deploy/pilot/pilot.py) reads the same variable.
CELLS_JSON = PILOT / os.environ.get("PILOT_CELLS", "cells.json")
# A cells file that names a bundle of its own has its own folder, as in pilot.py (use_bundle).
BUNDLE = json.loads(CELLS_JSON.read_text(encoding="utf-8")).get("bundle")
PILOT_RUN = PILOT / (f"run-{BUNDLE}" if BUNDLE else "run")
UNITS_TXT = HARNESS_REPO / "experiments/harness/pilot/units.txt"
UNITS_DIR = MAIN_REPO / "experiments/sample/out/units"
UNITS_CSV = MAIN_REPO / "experiments/sample/frozen/development-pilot.csv"
RUN_ORDER = MAIN_REPO / "experiments/sample/frozen/run_order.csv"   # the units of a main-run cell, in their order
PROMPTS_DIR = MAIN_REPO / "experiments/prompts"
SCHEMAS = HARNESS_REPO / "schemas/treatments"
# The database tool: the address the bundle printed when it started (run/addresses.json; on the university
# server 10.42.0.1, the cluster's bridge), else the local one. The driver runs on the bundle's machine.
DBTOOL = (json.loads((PILOT_RUN / "addresses.json").read_text(encoding="utf-8"))["tool"]
          if (PILOT_RUN / "addresses.json").exists() else "http://127.0.0.1:28080")
OUT = PILOT_RUN / "lane"                             # everything the driver writes (not tracked)

# The five development units of the proof of concept, in the order of 17 November 2026.
DEV5 = ["u4bd4e5399703", "u0412edda3142", "u6ccb15bfa361", "u80afca1f8808", "u1e92954b6acd"]


def read_env(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, sep, value = line.partition("=")
        if sep and not key.strip().startswith("#"):
            out[key.strip()] = value.strip()
    return out


SRW_ENV = read_env(PILOT_RUN / "srw.env")
KEYS = read_env(PILOT_RUN / "keys.env")


def env_name(cell_id: str) -> str:
    return cell_id.upper().replace("-", "_")


def token_of_cell(cell_id: str) -> str:
    """The pilot had one account per cell (SRW_TOKEN_<CELL>); since SRW 0.5.0 one token carries every cell."""
    return SRW_ENV.get(f"SRW_TOKEN_{env_name(cell_id)}") or SRW_ENV["SRW_TOKEN"]


def key_of_cell(cell_id: str) -> str:
    return KEYS[f"DBTOOL_KEY_{env_name(cell_id)}"]


def cells_config() -> dict:
    return json.loads(CELLS_JSON.read_text(encoding="utf-8"))


def cell_of(cell_id: str) -> dict:
    for cell in cells_config()["cells"]:
        if cell["id"] == cell_id:
            return cell
    raise SystemExit(f"no cell {cell_id} in {CELLS_JSON}")


def setup_of(cell_id: str) -> dict:
    return json.loads((PILOT_RUN / "setup" / f"{cell_id}.json").read_text(encoding="utf-8"))


def now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


UNSAFE = ssl.create_default_context()                # K3D: self-signed certificate
UNSAFE.check_hostname, UNSAFE.verify_mode = False, ssl.CERT_NONE


def http(method: str, url: str, body: dict | None = None, headers: dict | None = None, timeout: int = 60):
    """(status, JSON answer). A refused connection, a timeout or a 200 that is not JSON (SRW's address
    answers with the Cockpit's page while its API restarts) count as 503: the caller polls on."""
    data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
    request = urllib.request.Request(url, data=data, method=method,
                                     headers={"Content-Type": "application/json", **(headers or {})})
    try:
        with urllib.request.urlopen(request, timeout=timeout, context=UNSAFE if url.startswith("https") else None) as response:
            raw = response.read().decode("utf-8")
            try:
                return response.status, json.loads(raw) if raw.strip() else {}
            except ValueError:
                return 503, {"raw": raw[:300], "not_json": True}
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8", "replace")
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, {"raw": raw[:600]}
    except (urllib.error.URLError, TimeoutError, ConnectionError, OSError) as error:
        return 503, {"error": f"{type(error).__name__}: {error}"}


class SrwClient:
    def __init__(self, token: str, api: str | None = None):
        self.token, self.api = token, api or SRW_ENV["SRW_API"]

    def call(self, method: str, path: str, body: dict | None = None, timeout: int = 60):
        return http(method, self.api + path, body, {"Authorization": f"Bearer {self.token}"}, timeout)


def tool_control(cell_id: str, method: str, body: dict | None = None) -> dict:
    status, answer = http(method, f"{DBTOOL}/cells/{cell_id}/unit", body, {"X-Harness-Key": KEYS["DBTOOL_CONTROL_KEY"]})
    if status != 200:
        raise RuntimeError(f"database tool: {method} unit of {cell_id} answered {status}: {answer}")
    return answer


def tool_snapshot(cell_id: str, reason: str) -> dict | None:
    """A snapshot of a cell's graph outside a unit. None when the database tool keeps no snapshots."""
    status, answer = http("POST", f"{DBTOOL}/cells/{cell_id}/snapshot", {"reason": reason},
                          {"X-Harness-Key": KEYS["DBTOOL_CONTROL_KEY"]}, timeout=1800)
    if status == 200:
        return answer["snapshot"]
    if "no snapshot folder" in str(answer.get("message")):
        return None
    raise RuntimeError(f"database tool: snapshot of {cell_id} answered {status}: {answer}")


def tool_restore(cell_id: str, file: str, void: dict) -> dict:
    """Set a cell's graph back to one of its snapshots. The answer says whether that could be proved."""
    status, answer = http("POST", f"{DBTOOL}/cells/{cell_id}/restore", {"file": file, "void": void},
                          {"X-Harness-Key": KEYS["DBTOOL_CONTROL_KEY"]}, timeout=3600)
    if status != 200:
        raise RuntimeError(f"database tool: restore of {cell_id} to {file} answered {status}: {answer}")
    return answer["restore"]


def tool_health() -> dict:
    return http("GET", f"{DBTOOL}/health")[1]


def pilot_units() -> list[dict]:
    """The twelve pilot units in the order of a cell: unit_id, source_id, stratum."""
    rows = []
    for line in UNITS_TXT.read_text(encoding="utf-8").splitlines():
        if line.strip() and not line.startswith("#"):
            unit_id, source_id, stratum = line.split("\t")
            rows.append({"unit_id": unit_id, "source_id": source_id, "stratum": stratum})
    return rows


def main_units() -> list[dict]:
    """The units of a cell of the main run, in the one order every cell takes them (experiments/sample/run_order.py:
    the held-out, development, canary and twin units of the frozen manifest, ordered by a hash of the manifest
    and the unit id). The file has to be the order of the manifest that lies beside it."""
    if not RUN_ORDER.is_file():
        raise SystemExit(f"no {RUN_ORDER}; write it with experiments/sample/run_order.py in the main checkout")
    manifest = hashlib.sha256((RUN_ORDER.parent / "manifest.csv").read_bytes()).hexdigest()
    with RUN_ORDER.open(encoding="utf-8", newline="") as handle:
        rows = list(csv.DictReader(handle))
    if not rows or any(row["manifest_sha256"] != manifest for row in rows):
        raise SystemExit(f"{RUN_ORDER.name} was not made from the manifest beside it ({manifest[:12]}...)")
    if [int(row["position"]) for row in rows] != list(range(1, len(rows) + 1)):
        raise SystemExit(f"{RUN_ORDER.name}: the positions are not 1 to {len(rows)}")
    missing = [row["unit_id"] for row in rows if not (UNITS_DIR / f"{row['unit_id']}.txt").is_file()]
    if missing:
        raise SystemExit(f"{len(missing)} unit texts are missing in {UNITS_DIR} (first: {missing[0]}); "
                         "write them with experiments/sample/cut_units.py in the main checkout")
    return [{"unit_id": row["unit_id"], "source_id": row["source_id"], "stratum": row["stratum"]} for row in rows]


def development_unit(unit_id: str) -> dict:
    with UNITS_CSV.open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            if row["unit_id"] == unit_id:
                if row["bucket"] != "development":
                    raise SystemExit(f"{unit_id} is not a development unit")
                return {"unit_id": unit_id, "source_id": row["source_id"], "stratum": row["stratum"]}
    raise SystemExit(f"{unit_id} is not in {UNITS_CSV.name}")


# ---------------------------------------------------------------------------------------------------
# SRW's records, read through its API with the run token (since 6 December 2026; the pilot read the
# audit database through kubectl on k3d). /api/requests/{id} answers with the same row as the database.

def records_client() -> SrwClient:
    return SrwClient(SRW_ENV["SRW_TOKEN"])


def pages(client: SrwClient, path: str, limit: int = 100) -> list[dict]:
    """Every entry of a paged SRW list (entries, hasMore), in its own order."""
    out, offset = [], 0
    while True:
        code, page = client.call("GET", f"{path}{'&' if '?' in path else '?'}limit={limit}&offset={offset}", timeout=120)
        if code != 200:
            raise RuntimeError(f"SRW {path}: {code} {str(page)[:300]}")
        entries = page.get("entries") or []
        out.extend(entries)
        offset += len(entries)
        if not entries or not page.get("hasMore"):
            return out


def tokens_so_far(job_id: str) -> int:
    """Input plus output tokens of a job's model calls recorded so far (SRW's audit store, through the API)."""
    total = 0
    for entry in pages(records_client(), f"/jobs/{job_id}/llm-requests"):
        usage = entry.get("token_usage") or {}
        total += (usage.get("prompt_tokens") or 0) + (usage.get("completion_tokens") or 0)
    return total


def tokens_of(usage: dict) -> dict:
    details_in = usage.get("prompt_tokens_details") or {}
    details_out = usage.get("completion_tokens_details") or {}
    cached = usage.get("prompt_cache_hit_tokens", details_in.get("cached_tokens"))
    prompt = usage.get("prompt_tokens")
    return {
        "input": prompt,
        "input_cached": cached,
        "input_not_cached": usage.get("prompt_cache_miss_tokens",
                                      (prompt - cached) if prompt is not None and cached is not None else None),
        "output": usage.get("completion_tokens"),
        "reasoning": details_out.get("reasoning_tokens"),
    }


def export(job_id: str, since: str, target: Path) -> dict:
    """SRW's records of one job: one line per model call (compact), the complete rows (gzip), one line
    per tool step. Returns counts and sums for the summary."""
    target.mkdir(parents=True, exist_ok=True)
    client = records_client()
    moment = lambda value: datetime.datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    floor = moment(since) - datetime.timedelta(hours=1)
    later = lambda row: moment(row.get("timestamp")) >= floor
    rows = []
    for entry in pages(client, f"/jobs/{job_id}/llm-requests"):
        code, row = client.call("GET", f"/requests/{entry['id']}", timeout=120)
        if code != 200:
            raise RuntimeError(f"SRW /requests/{entry['id']}: {code} {str(row)[:300]}")
        rows.append(row)
    rows = sorted((row for row in rows if later(row)), key=lambda row: (str(row.get("timestamp")), row.get("id") or 0))
    with gzip.open(target / f"{job_id}.llm_requests.full.jsonl.gz", "wt", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")
    calls = []
    for row in rows:
        request, response = row.get("request") or {}, row.get("response") or {}
        metrics, metadata = row.get("metrics") or {}, row.get("metadata") or {}
        usage = metrics.get("token_usage") or {}
        streamed = metrics.get("usage_metadata") or {}
        if not usage and streamed:
            usage = {"prompt_tokens": streamed.get("input_tokens"), "completion_tokens": streamed.get("output_tokens"),
                     "prompt_tokens_details": {"cached_tokens": (streamed.get("input_token_details") or {}).get("cache_read")},
                     "completion_tokens_details": {"reasoning_tokens": (streamed.get("output_token_details") or {}).get("reasoning")}}
        meta = response.get("response_metadata") or {}
        wire = request.get("wire") or []
        extra = response.get("additional_kwargs") or {}
        reasoning = extra.get("reasoning_content") or extra.get("reasoning") or ""
        calls.append({
            "job_id": job_id, "call_id": row["id"], "step_index": row.get("iteration"), "call_type": row.get("call_type"),
            "status": metadata.get("status", "ok"), "rejected_by": metadata.get("rejected") or metadata.get("guard"),
            "error": metadata.get("error") or row.get("error"),
            "attempt": metrics.get("attempt"),
            "request_started_at": metrics.get("started_at"), "row_written_at": row.get("timestamp"),
            "latency_ms": row.get("latency_ms"),
            "requests_on_the_wire": [
                {key: entry.get(key) for key in ("sent_at", "status", "elapsed_ms", "error", "retry_after", "params", "shape", "bytes", "sha256")}
                for entry in wire],
            "returned_model": meta.get("model_name") or meta.get("model"),
            "system_fingerprint": meta.get("system_fingerprint"),
            "finish_reason": meta.get("finish_reason"),
            "tokens": tokens_of(usage),
            "reasoning_chars": len(reasoning) if isinstance(reasoning, str) else None,
            "tool_calls": [call.get("name") for call in (response.get("tool_calls") or [])],
            "reply_text": (response.get("content") if isinstance(response.get("content"), str) else None) if not response.get("tool_calls") else None,
        })
    with (target / f"{job_id}.model_calls.jsonl").open("w", encoding="utf-8") as handle:
        for call in calls:
            handle.write(json.dumps(call, ensure_ascii=False) + "\n")
    steps = [json.dumps(step, ensure_ascii=False) for step in sorted(
        (step for step in pages(client, f"/jobs/{job_id}/audit?order=asc", limit=200) if later(step)),
        key=lambda step: (str(step.get("timestamp")), step.get("id") or 0))]
    (target / f"{job_id}.agent_audit.jsonl").write_text("\n".join(steps) + ("\n" if steps else ""), encoding="utf-8")
    main = [call for call in calls if call["call_type"] == "main"]
    total = lambda kind: sum((call["tokens"][kind] or 0) for call in calls)
    names = [name for call in calls for name in call["tool_calls"]]
    step_types = {}
    for line in steps:
        kind = json.loads(line).get("step_type")
        step_types[kind] = step_types.get(kind, 0) + 1
    return {
        "model_calls": len(calls), "main_calls": len(main), "calls_not_ok": sum(call["status"] != "ok" for call in calls),
        "tool_calls": len(names),
        "tool_calls_by_name": {name: names.count(name) for name in sorted(set(names))},
        "tokens": {kind: total(kind) for kind in ("input", "input_cached", "input_not_cached", "output", "reasoning")},
        "largest_output": max(((call["tokens"]["output"] or 0) for call in calls), default=0),
        "model_seconds": round(sum((call["latency_ms"] or 0) for call in calls) / 1000, 1),
        "returned_models": sorted({call["returned_model"] for call in calls if call["returned_model"]}),
        "finish_reasons": sorted({str(call["finish_reason"]) for call in calls}),
        "calls_without_reasoning": sum(1 for call in calls if not call["reasoning_chars"]),
        "last_reply": next((call["reply_text"] for call in reversed(main) if call["reply_text"]), None),
        "audit_rows": len(steps),
        "audit_step_types": step_types,
        **compaction_of(rows, step_types),
    }


def compaction_of(rows: list[dict], step_types: dict) -> dict:
    """Was the job's context compacted? SRW's own sign: the number of messages it sends falls from one request
    to the next, or a model call that is not the job's own (a summary) appears, or an audit step names it."""
    counts = [((row.get("request") or {}).get("message_count")) for row in rows if row.get("call_type") == "main"]
    counts = [count for count in counts if isinstance(count, int)]
    drops = sum(1 for a, b in zip(counts, counts[1:]) if b < a)
    other_calls = sorted({str(row.get("call_type")) for row in rows if row.get("call_type") != "main"})
    audit = sorted(kind for kind in step_types if kind and "compact" in kind)
    contexts = [((row.get("metrics") or {}).get("token_usage") or {}).get("prompt_tokens") or 0 for row in rows]
    return {"compacted": bool(drops or other_calls or audit), "message_count_drops": drops,
            "calls_not_main": other_calls, "compaction_audit_steps": audit, "largest_context": max(contexts, default=0)}


# ---------------------------------------------------------------------------------------------------
# The station's stack id (read through the dev cluster's model router, which reaches the station)

STATION_ENV = Path("/data/thesis/secrets/station.env")   # STATION_URL and STATION_KEY; only `thesis` can read it


def stack_id() -> dict:
    """The station's stack id and what it is made of: GET <station>/stack with the station's key, from the
    bundle's machine (the university server, which the station admits). Never stops a pass: a missing or
    failed read is returned as an error and the report says so."""
    try:
        if not STATION_ENV.exists():
            return {"error": f"no {STATION_ENV}", "read_at": now()}
        station = read_env(STATION_ENV)
        code, data = http("GET", station["STATION_URL"].rstrip("/") + "/stack", None,
                          {"Authorization": "Bearer " + station["STATION_KEY"]}, timeout=15)
        if code != 200:
            return {"error": f"{code} {str(data)[:300]}", "read_at": now()}
        return {**data, "read_at": now()}
    except Exception as error:
        return {"error": f"{type(error).__name__}: {error}", "read_at": now()}
