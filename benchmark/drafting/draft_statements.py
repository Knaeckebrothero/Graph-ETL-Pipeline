#!/usr/bin/env python3
"""Draft the statements of the held-out units with the drafting model.

Every held-out unit of the frozen sample is drafted except the units of frozen/blind_subset.csv, which the
author codes by hand before any draft of them exists (decision on a language model as judge, amended
10 December 2026). The instruction is the codebook: its sections 2 to 4 and its two annexes, cut from
benchmark/codebook.md by this program, followed by the fixed reply form of reply_form.md. One request per
unit: the instruction, then the unit exactly as the run agents get it.

    python benchmark/drafting/draft_statements.py instruction                  # print the instruction and its hash
    python benchmark/drafting/draft_statements.py plan --model MODEL           # counts, sizes, estimated cost; no network
    python benchmark/drafting/draft_statements.py trial-list --write           # draw the trial units again
    python benchmark/drafting/draft_statements.py trial --model MODEL --effort high --out trial-01
    python benchmark/drafting/draft_statements.py run --model MODEL --effort high --out run-01 --max-usd 80
    python benchmark/drafting/draft_statements.py status --out run-01          # what is stored and what it cost; no network

The guard: the list of the run is built from frozen/manifest.csv (bucket held-out) minus frozen/blind_subset.csv.
The program stops before any request if that list is not exactly 384 units, if a unit of the blind subset is in
it, or if a unit file does not have the hash the manifest records. A unit of the blind subset named by hand is
refused, and no file of such a unit is ever opened. The trial takes units of the bucket unselected only.

What is stored: one file per unit and attempt under benchmark/drafts/<name>/units/, holding the reply as it
came, the hashes of unit and instruction, the settings of the request, the model id the provider returned,
the token usage and the stop reason. A stored file is never written again. A request that fails, is refused,
is cut off or does not hold the reply form is run a second time and then left as it is; no other model steps
in. The API key is read from the environment variable ANTHROPIC_API_KEY and is neither printed nor stored.
A key that works in several workspaces needs the workspace id in ANTHROPIC_WORKSPACE_ID as well; it is sent
as a header and is not stored either.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
import re
import subprocess
import sys
import time
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
SAMPLE = REPO / "experiments" / "sample"
MANIFEST = SAMPLE / "frozen" / "manifest.csv"
BLIND = SAMPLE / "frozen" / "blind_subset.csv"
RUN_ORDER = SAMPLE / "frozen" / "run_order.csv"
SIZING = SAMPLE / "design" / "sizing_units.csv"
UNITS = SAMPLE / "out" / "units"
CODEBOOK = REPO / "benchmark" / "codebook.md"
REPLY_FORM = HERE / "reply_form.md"
TRIAL_UNITS = HERE / "trial_units.csv"
DRAFTS = REPO / "benchmark" / "drafts"

EXPECTED_UNITS = 384     # held-out units of the frozen sample without the blind subset
EXPECTED_BLIND = 24

# What the codebook's own table of readers says the drafting model works by. The cut below follows it.
ROLE_SENTENCE = "sections 2 to 4 and the two annexes are its instructions"

PREAMBLE = """\
You draft the statements of one source unit for the answer key of a benchmark. The benchmark is about waste \
rules for a household in Frankfurt am Main and for the campus of the Frankfurt University of Applied Sciences, \
with the rules of Munich and Berlin, the federal law behind them and a product catalogue.

The answer key lists what each source unit says, one full rule or fact per statement. Graphs built from the \
same units are scored against it later. A statement therefore says exactly what the unit says, in the unit's \
words, and nothing the unit does not say. A person checks every statement you draft against the unit.

The codebook below is your instruction. Sections 2 to 4 say what one statement is, which statements are inside \
the population, and how each slot is filled. Annex B lists the groups of the federal waste-code list that are \
inside. Annex A belongs to the tag *jurisdiction*, which a coder sets by hand; you do not set it.

The user message holds exactly one unit, as every reader gets it: a short head (the document, where it \
applies, the part) and, below a line of three hyphens, the text or the rows. Draft every statement of this \
unit: those inside the population with all their slots, those outside with their sentence and anchor only. \
Work from the unit alone. Where the unit points to another section, law or list, do not fill in what stands \
there.

Reply in the form given at the end, and with nothing else."""

EFFORTS = ("low", "medium", "high", "xhigh", "max")

# The values of the slots with a fixed list, as the codebook gives them (4.3, 4.4, 4.8) and reply_form.md repeats them.
SCOPES = ("DE", "DE-HE", "DE-BY", "DE-BE", "06412000", "09162000", "11000000", "06412000/FRA-UAS", "none")
MODALITIES = ("must", "may", "must not")
KINDS = ("product", "waste-code", "statute", "definition", "fee-charging", "fee", "route-conditional", "campus-place",
         "route-stream", "route-place", "site", "bin", "service", "duty")
OUTSIDE_SLOTS = ("inside", "anchor", "sentence")
INSIDE_SLOTS = OUTSIDE_SLOTS + ("subject", "predicate", "object", "scope", "modality", "condition", "valid_from",
                                "valid_until", "priority", "kind", "second_kind", "note")

# List prices in US dollars per million tokens, as read on the provider's price page on 20 December 2026.
# Check them before a run; --price-in, --price-out and --price-cache-read replace them.
PRICES = {
    "claude-opus-5-5": {"input": 4.00, "output": 20.00, "cache_read": 0.20},
    "claude-sonnet-5-5": {"input": 2.00, "output": 10.00, "cache_read": 0.10},
}
CACHE_WRITE_FACTOR = {"5m": 1.25, "1h": 2.0}     # times the input price
BATCH_FACTOR = 0.5                               # batch mode: half of every price

# Estimates for `plan`, before anything has been measured. Bytes per token of German text and of table rows;
# tokens of written reply per token of unit text; tokens of thinking per token of written reply.
SCENARIOS = {
    "low": {"bytes_per_token": 3.5, "reply_per_unit_token": 2.0, "thinking_per_reply_token": 0.5},
    "middle": {"bytes_per_token": 3.0, "reply_per_unit_token": 3.0, "thinking_per_reply_token": 1.0},
    "high": {"bytes_per_token": 2.5, "reply_per_unit_token": 4.0, "thinking_per_reply_token": 2.0},
}

# How many trial units per kind of source. The campus workbook, the Frankfurt lists, the Frankfurt and Berlin
# statutes and the strategy report have no unit outside the sample; the student list stands in for the lists.
TRIAL_PLAN = (("federal law", 3), ("Munich statutes", 3), ("federal code list", 2), ("catalogue", 2),
              ("Munich site lists", 1), ("student A-to-Z list", 2))
TRIAL_FIELDS = ("unit_id", "kind_of_source", "source_id", "locator", "stratum", "unit_bytes")


# ------------------------------------------------------------------------------------------------ the sample

def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_rows(path: Path) -> list[dict]:
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


class Sample:
    """The frozen manifest and the blind subset, read once."""

    def __init__(self, manifest: Path = MANIFEST, blind: Path = BLIND, units_dir: Path = UNITS,
                 run_order: Path = RUN_ORDER):
        rows = read_rows(manifest)
        self.by_id = {row["unit_id"]: row for row in rows}
        if len(self.by_id) != len(rows):
            raise SystemExit(f"{manifest} names a unit twice")
        self.manifest_sha256 = sha256_bytes(manifest.read_bytes())
        blind_rows = read_rows(blind)
        self.blind = {row["unit_id"] for row in blind_rows}
        if len(blind_rows) != EXPECTED_BLIND or len(self.blind) != EXPECTED_BLIND:
            raise SystemExit(f"{blind} holds {len(self.blind)} units, expected {EXPECTED_BLIND}")
        for row in blind_rows:
            if row["manifest_sha256"] != self.manifest_sha256:
                raise SystemExit(f"{blind} was drawn from another manifest than {manifest}")
            if self.by_id.get(row["unit_id"], {}).get("bucket") != "held-out":
                raise SystemExit(f"{row['unit_id']} of {blind} is not a held-out unit of the manifest")
        self.units_dir = units_dir
        self.position = {}
        if run_order.is_file():
            self.position = {row["unit_id"]: int(row["position"]) for row in read_rows(run_order)}

    def refuse_blind(self, unit_ids) -> None:
        hit = sorted(set(unit_ids) & self.blind)
        if hit:
            raise SystemExit("refused: " + ", ".join(hit) + " belong to the units that are coded by hand first "
                             "(frozen/blind_subset.csv). No draft of them is made.")

    def held_out(self, only: list[str] | None = None, expected: int = EXPECTED_UNITS) -> list[dict]:
        """The units of the run: held-out without the blind subset, in the order of the run."""
        if only:
            self.refuse_blind(only)
        rows = [row for row in self.by_id.values() if row["bucket"] == "held-out" and row["unit_id"] not in self.blind]
        self.refuse_blind(row["unit_id"] for row in rows)
        if len(rows) != expected:
            raise SystemExit(f"the list of the run holds {len(rows)} units, expected {expected}. Nothing is sent.")
        rows.sort(key=lambda row: (self.position.get(row["unit_id"], 10 ** 9), row["unit_id"]))
        if only:
            allowed = {row["unit_id"] for row in rows}
            unknown = [unit_id for unit_id in only if unit_id not in allowed]
            if unknown:
                raise SystemExit("not units of the run: " + ", ".join(unknown))
            rows = [row for row in rows if row["unit_id"] in set(only)]
        return rows

    def trial(self, unit_ids: list[str]) -> list[dict]:
        """Units for a trial: bucket unselected only."""
        self.refuse_blind(unit_ids)
        rows = []
        for unit_id in unit_ids:
            row = self.by_id.get(unit_id)
            if row is None:
                raise SystemExit(f"{unit_id} is not in the manifest")
            if row["bucket"] != "unselected":
                raise SystemExit(f"refused: {unit_id} is in the bucket {row['bucket']}. A trial takes units of the "
                                 "bucket unselected only.")
            rows.append(row)
        return rows

    def text(self, row: dict) -> str:
        """The unit as the run agents get it. Stops if the file does not have the recorded hash."""
        unit_id = row["unit_id"]
        if unit_id in self.blind:
            raise SystemExit(f"refused: the file of {unit_id} is not opened (frozen/blind_subset.csv)")
        path = self.units_dir / f"{unit_id}.txt"
        if not path.is_file():
            raise SystemExit(f"{path} is missing. Cut the units first (experiments/sample/cut_units.py).")
        data = path.read_bytes()
        if sha256_bytes(data) != row["unit_sha256"] or sha256_bytes(data) != self.by_id[unit_id]["unit_sha256"]:
            raise SystemExit(f"{path} does not have the hash the manifest records. Nothing is sent.")
        return data.decode("utf-8")

    def texts(self, rows: list[dict]) -> dict[str, str]:
        """Read and check every unit before the first request."""
        self.refuse_blind(row["unit_id"] for row in rows)
        return {row["unit_id"]: self.text(row) for row in rows}


def kind_of_source(row: dict) -> str:
    source, stratum = row["source_id"], row["stratum"]
    if source == "avv-workbook":
        return "campus workbook"
    if source == "frankfurt-zero-waste-city":
        return "Frankfurt strategy report"
    if source == "bund-avv":
        return "federal law" if stratum == "free text" else "federal code list"
    if source.startswith("bund-"):
        return "federal law"
    if source.startswith("berlin-"):
        return "Berlin statutes"
    if source.startswith("muenchen-od-"):
        return "Munich site lists"
    if source.startswith("muenchen-"):
        return "Munich statutes"
    if source.startswith(("frankfurt-abfallsatzung", "frankfurt-abfallgebuehrensatzung")):
        return "Frankfurt statutes"
    if source == "open-beauty-facts":
        return "catalogue"
    if source == "group3-abfall-abc-csv":
        return "student A-to-Z list"
    if source.startswith(("fes-", "recyclingzentrum-")):
        return "Frankfurt operators' lists and facility map"
    return "other"


def draw_trial(sample: Sample, codebook: Path = CODEBOOK) -> list[dict]:
    """About a dozen units outside the sample, by a fixed rule: per kind of source the first units in the order
    of SHA-256("drafting-trial:<SHA-256 of the manifest>:<unit id>"). Units the codebook quotes and the units of
    the sizing annotation, which it names by their labels, are left out: the instruction holds statements of
    theirs."""
    book = codebook.read_text(encoding="utf-8")
    quoted = set(re.findall(r"\bu[0-9a-f]{12}\b", book)) | {row["unit_id"] for row in read_rows(SIZING)}
    book = " ".join(book.split())
    kinds = {kind for kind, _ in TRIAL_PLAN}
    pool = defaultdict(list)
    for row in sample.by_id.values():
        if row["bucket"] != "unselected" or row["unit_id"] in quoted or kind_of_source(row) not in kinds:
            continue
        body = " ".join(sample.text(row).partition("\n---\n")[2].split())
        if any(body[start:start + 40] in book for start in range(0, max(1, len(body) - 39), 8)):
            continue                      # the codebook quotes a passage of this unit without naming it
        pool[kind_of_source(row)].append(row)
    drawn = []
    for kind, number in TRIAL_PLAN:
        rows = sorted(pool[kind], key=lambda row: sha256_bytes(
            f"drafting-trial:{sample.manifest_sha256}:{row['unit_id']}".encode("utf-8")))
        if len(rows) < number:
            raise SystemExit(f"only {len(rows)} units outside the sample of the kind {kind!r}")
        drawn += [{"unit_id": row["unit_id"], "kind_of_source": kind, "source_id": row["source_id"],
                   "locator": row["locator"], "stratum": row["stratum"], "unit_bytes": row["unit_bytes"]}
                  for row in rows[:number]]
    return drawn


def trial_text(rows: list[dict]) -> str:
    handle = io.StringIO()
    writer = csv.DictWriter(handle, fieldnames=TRIAL_FIELDS, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return handle.getvalue()


# ------------------------------------------------------------------------------------------- the instruction

def build_instruction(codebook: Path = CODEBOOK, reply_form: Path = REPLY_FORM) -> str:
    text = codebook.read_text(encoding="utf-8")
    if ROLE_SENTENCE not in text:
        raise SystemExit(f"{codebook} no longer says that {ROLE_SENTENCE!r}; the cut of the instruction must follow it")
    try:
        start, end = text.index("\n## 2. "), text.index("\n## 5. ")
        annex_a = text.index("\n## Annex A.")
        text.index("\n## Annex B.", annex_a)
    except ValueError:
        raise SystemExit(f"{codebook} does not hold sections 2 to 5 and both annexes under their headings")
    parts = (PREAMBLE, "# Codebook for the answer key: sections 2 to 4 and the annexes",
             text[start:end].strip(), text[annex_a:].strip(), reply_form.read_text(encoding="utf-8").strip())
    return "\n\n".join(parts) + "\n"


def git_state() -> dict:
    def git(*args):
        try:
            return subprocess.run(("git", "-C", str(REPO), *args), capture_output=True, text=True,
                                  check=True).stdout.strip()
        except (OSError, subprocess.CalledProcessError):
            return None
    return {"commit": git("rev-parse", "HEAD"),
            "codebook_differs_from_commit": bool(git("status", "--porcelain", "--", str(CODEBOOK)))}


# ------------------------------------------------------------------------------------------- cost and usage

def prices_for(args) -> dict:
    prices = dict(PRICES.get(args.model, {}))
    for key, value in (("input", args.price_in), ("output", args.price_out), ("cache_read", args.price_cache_read)):
        if value is not None:
            prices[key] = value
    if set(prices) != {"input", "output", "cache_read"}:
        raise SystemExit(f"no prices known for {args.model}: give --price-in, --price-out and --price-cache-read "
                         "(US dollars per million tokens)")
    return prices


def cost_of(usage: dict | None, prices: dict, cache_ttl: str | None, batch: bool) -> float:
    """US dollars of one request, from the usage the provider returned."""
    if not usage:
        return 0.0
    write = CACHE_WRITE_FACTOR.get(cache_ttl or "5m", 1.25)
    dollars = ((usage.get("input_tokens") or 0) * prices["input"]
               + (usage.get("cache_creation_input_tokens") or 0) * prices["input"] * write
               + (usage.get("cache_read_input_tokens") or 0) * prices["cache_read"]
               + (usage.get("output_tokens") or 0) * prices["output"]) / 1e6
    return dollars * (BATCH_FACTOR if batch else 1.0)


def estimate(rows: list[dict], instruction_bytes: int, prices: dict, scenario: dict, batch: bool,
             instruction_cached: bool) -> dict:
    """Tokens and dollars of drafting these units, from sizes alone."""
    per = scenario["bytes_per_token"]
    unit_tokens = sum(int(row["unit_bytes"]) for row in rows) / per
    instruction_tokens = instruction_bytes / per
    reply = unit_tokens * scenario["reply_per_unit_token"]
    output = reply * (1 + scenario["thinking_per_reply_token"])
    if instruction_cached:      # one write, then reads
        instruction_dollars = (instruction_tokens * prices["input"] * CACHE_WRITE_FACTOR["1h"]
                               + instruction_tokens * (len(rows) - 1) * prices["cache_read"]) / 1e6
    else:
        instruction_dollars = instruction_tokens * len(rows) * prices["input"] / 1e6
    dollars = instruction_dollars + (unit_tokens * prices["input"] + output * prices["output"]) / 1e6
    return {"unit_tokens": round(unit_tokens), "instruction_tokens_per_request": round(instruction_tokens),
            "reply_tokens": round(reply), "output_tokens": round(output),
            "usd": dollars * (BATCH_FACTOR if batch else 1.0)}


# ------------------------------------------------------------------------------------------------ the reply

def reply_text(message: dict) -> str:
    return "".join(block.get("text", "") for block in message.get("content", []) if block.get("type") == "text")


def parse_reply(text: str) -> tuple[dict, bool]:
    """The reply as an object, and whether it came inside a code fence. Raises ValueError if it is not the form."""
    body, fenced = text.strip(), False
    match = re.fullmatch(r"```[a-zA-Z]*\s*\n(.*?)\n?```", body, flags=re.S)
    if match:
        body, fenced = match.group(1).strip(), True
    value = json.loads(body)
    if not isinstance(value, dict) or not isinstance(value.get("statements"), list):
        raise ValueError("the reply is not an object with a list 'statements'")
    return value, fenced


def judge(record: dict) -> str:
    """'ok', or why this attempt has to be run again."""
    result = record["result"]
    if result.get("type") != "succeeded":
        return str(result.get("type"))
    message = result.get("message") or {}
    if message.get("stop_reason") != "end_turn":
        return f"stop reason {message.get('stop_reason')}"
    try:
        parse_reply(reply_text(message))
    except ValueError as error:      # json.JSONDecodeError is a ValueError
        return f"not the reply form: {error}"
    return "ok"


# -------------------------------------------------------------------------------------------------- a run

def now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def workspace_header() -> dict:
    """A key that works in several workspaces has to name one with every request. The workspace id is read from
    the environment variable ANTHROPIC_WORKSPACE_ID; a key that belongs to one workspace needs none."""
    workspace = os.environ.get("ANTHROPIC_WORKSPACE_ID", "").strip()
    return {"anthropic-workspace-id": workspace} if workspace else {}


def need_sdk():
    try:
        import anthropic
        from anthropic.types import message_create_params
    except ImportError:
        raise SystemExit("the package anthropic is not installed in this Python environment")
    if "output_config" not in message_create_params.MessageCreateParamsBase.__annotations__:
        raise SystemExit(f"the installed package anthropic ({anthropic.__version__}) is too old: it does not know "
                         "output_config, which sets the effort. Install a current release.")
    return anthropic


def build_params(model: str, instruction: str, unit_text: str, max_tokens: int, effort: str,
                 cache_ttl: str | None) -> dict:
    """The request for one unit. Thinking is adaptive on the models in question and its depth follows the effort;
    no sampling value is sent, because these models accept none."""
    system = {"type": "text", "text": instruction}
    if cache_ttl == "5m":
        system["cache_control"] = {"type": "ephemeral"}
    elif cache_ttl == "1h":
        system["cache_control"] = {"type": "ephemeral", "ttl": "1h"}
    return {"model": model, "max_tokens": max_tokens, "system": [system],
            "messages": [{"role": "user", "content": unit_text}],
            "thinking": {"type": "adaptive"}, "output_config": {"effort": effort}}


class Run:
    """One folder under benchmark/drafts/: the instruction, the settings, one file per unit and attempt."""

    FIXED = ("kind", "model", "effort", "max_tokens", "instruction_sha256")

    def __init__(self, folder: Path, kind: str, args, instruction: str, prices: dict, sample: Sample):
        self.folder, self.units_dir = folder, folder / "units"
        self.kind, self.args, self.instruction, self.prices, self.sample = kind, args, instruction, prices, sample
        self.instruction_sha256 = sha256_bytes(instruction.encode("utf-8"))
        settings = {"kind": kind, "model": args.model, "effort": args.effort, "max_tokens": args.max_tokens,
                    "instruction_sha256": self.instruction_sha256}
        run_file = folder / "run.json"
        if run_file.is_file():
            stored = json.loads(run_file.read_text(encoding="utf-8"))
            differing = [key for key in self.FIXED if stored.get(key) != settings[key]]
            if differing:
                raise SystemExit(f"{folder} was started with other settings ({', '.join(differing)}). "
                                 "Use another --out for another run.")
        else:
            self.units_dir.mkdir(parents=True, exist_ok=False)
            (folder / "instruction.txt").write_text(instruction, encoding="utf-8")
            settings.update({"created": now(), "manifest_sha256": sample.manifest_sha256,
                             "codebook_sha256": sha256_bytes(CODEBOOK.read_bytes()),
                             "reply_form_sha256": sha256_bytes(REPLY_FORM.read_bytes()),
                             "thinking": "adaptive", "prices_usd_per_million_tokens": prices,
                             "repository": git_state()})
            run_file.write_text(json.dumps(settings, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        self.state_file = folder / "state.json"
        self.state = (json.loads(self.state_file.read_text(encoding="utf-8")) if self.state_file.is_file()
                      else {"batches": []})

    # -- files

    def path(self, unit_id: str, attempt: int) -> Path:
        return self.units_dir / (f"{unit_id}.json" if attempt == 1 else f"{unit_id}.attempt{attempt}.json")

    def load(self, unit_id: str, attempt: int) -> dict | None:
        path = self.path(unit_id, attempt)
        return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None

    def store(self, row: dict, attempt: int, mode: str, batch_id: str | None, request: dict, result: dict) -> dict:
        record = {"unit_id": row["unit_id"], "attempt": attempt, "source_id": row["source_id"],
                  "locator": row["locator"], "stratum": row["stratum"], "bucket": row["bucket"],
                  "unit_sha256": row["unit_sha256"], "instruction_sha256": self.instruction_sha256,
                  "mode": mode, "batch_id": batch_id, "request": request, "result": result,
                  "received": now(), "sdk_version": need_sdk().__version__}
        with self.path(row["unit_id"], attempt).open("x", encoding="utf-8") as handle:     # never written twice
            handle.write(json.dumps(record, ensure_ascii=False, indent=1) + "\n")
        self.log({"event": "stored", "unit_id": row["unit_id"], "attempt": attempt, "verdict": judge(record)})
        return record

    def log(self, event: dict) -> None:
        with (self.folder / "log.jsonl").open("a", encoding="utf-8") as handle:
            handle.write(json.dumps({"time": now(), **event}, ensure_ascii=False) + "\n")

    def save_state(self) -> None:
        self.state_file.write_text(json.dumps(self.state, indent=1) + "\n", encoding="utf-8")

    def list_files(self) -> None:
        lines = []
        for path in sorted(self.folder.rglob("*")):
            if path.is_file() and path.name not in ("files.sha256", "state.json", "log.jsonl") \
                    and "checks" not in path.relative_to(self.folder).parts:
                lines.append(f"{sha256_bytes(path.read_bytes())}  {path.relative_to(self.folder).as_posix()}")
        (self.folder / "files.sha256").write_text("\n".join(lines) + "\n", encoding="utf-8")

    # -- where a unit stands

    def next_attempt(self, unit_id: str) -> int | None:
        """1 or 2 if that attempt has to be made, None if the unit is finished or under way."""
        if any(unit_id in batch["unit_ids"] and not batch["collected"] for batch in self.state["batches"]):
            return None
        first = self.load(unit_id, 1)
        if first is None:
            return 1
        if judge(first) == "ok" or self.path(unit_id, 2).is_file():
            return None
        return 2

    def records(self) -> list[dict]:
        return [json.loads(path.read_text(encoding="utf-8")) for path in sorted(self.units_dir.glob("*.json"))]

    def record_cost(self, record: dict) -> float:
        message = record["result"].get("message") or {}
        return cost_of(message.get("usage"), self.prices, record["request"].get("cache_ttl"), record["mode"] == "batch")

    def spent(self) -> float:
        dollars = sum(self.record_cost(record) for record in self.records())
        log = self.folder / "log.jsonl"
        if log.is_file():
            for line in log.read_text(encoding="utf-8").splitlines():
                event = json.loads(line)
                if event.get("event") == "prewarm":
                    dollars += cost_of(event.get("usage"), self.prices, event.get("cache_ttl"), False)
        return dollars

    def predicted(self, rows: list[dict], batch: bool) -> float:
        """What these units may cost: 1.3 times the measured dollars per byte of unit text, or the high estimate
        while nothing has been measured."""
        done = [record for record in self.records() if judge(record) == "ok"]
        measured_bytes = sum(int(self.sample.by_id[record["unit_id"]]["unit_bytes"]) for record in done)
        if len(done) >= 5 and measured_bytes:
            rate = sum(self.record_cost(record) / (BATCH_FACTOR if record["mode"] == "batch" else 1.0)
                       for record in done) / measured_bytes
            return 1.3 * rate * sum(int(row["unit_bytes"]) for row in rows) * (BATCH_FACTOR if batch else 1.0)
        return estimate(rows, len(self.instruction.encode("utf-8")), self.prices, SCENARIOS["high"], batch,
                        instruction_cached=False)["usd"]

    # -- requests

    def request_settings(self, attempt: int) -> dict:
        cache_ttl = None if self.args.no_cache else self.args.cache_ttl
        return {"model": self.args.model, "max_tokens": self.args.max_tokens, "effort": self.args.effort,
                "thinking": "adaptive", "cache_ttl": cache_ttl}

    def params(self, row: dict, texts: dict, attempt: int) -> tuple[dict, dict]:
        request = self.request_settings(attempt)
        first = self.load(row["unit_id"], 1) if attempt == 2 else None
        if first and ((first["result"].get("message") or {}).get("stop_reason") == "max_tokens"):
            request["max_tokens"] = min(2 * request["max_tokens"], self.args.max_tokens_ceiling)   # it was cut off
        return request, build_params(request["model"], self.instruction, texts[row["unit_id"]],
                                     request["max_tokens"], request["effort"], request["cache_ttl"])

    def client(self):
        anthropic = need_sdk()
        if not os.environ.get("ANTHROPIC_API_KEY"):
            raise SystemExit("ANTHROPIC_API_KEY is not set in the environment of this shell")
        return anthropic, anthropic.Anthropic(default_headers=workspace_header())

    def stop_for(self, anthropic, error: Exception) -> None:
        """Say what went wrong at the provider and stop. What is stored stays; the same command takes it up."""
        self.save_state()
        self.list_files()
        if isinstance(error, anthropic.AuthenticationError):
            raise SystemExit("the provider did not accept the key (authentication)")
        if isinstance(error, anthropic.PermissionDeniedError):
            raise SystemExit("the key is not allowed to do this (permission denied)")
        if isinstance(error, anthropic.NotFoundError):
            raise SystemExit(f"the provider does not know the model or the address: {error.message}")
        if isinstance(error, anthropic.BadRequestError):
            raise SystemExit(f"the provider rejected the request: {error.message}")
        if isinstance(error, anthropic.RateLimitError):
            raise SystemExit("the provider's rate limit still held after the retries of the library; start again later")
        if isinstance(error, anthropic.APIStatusError):
            raise SystemExit(f"the provider answered with status {error.status_code}: {error.message}")
        if isinstance(error, anthropic.APIConnectionError):
            raise SystemExit("no connection to the provider; start again later")
        raise error

    def prewarm(self, anthropic, client) -> None:
        """Write the instruction into the provider's cache with one request that asks for no output, so that the
        requests of the batch can read it."""
        request = self.request_settings(1)
        if request["cache_ttl"] is None or self.args.no_prewarm:
            return
        params = build_params(request["model"], self.instruction, "warmup", 0, request["effort"], request["cache_ttl"])
        try:
            message = client.messages.create(**params)
        except anthropic.BadRequestError as error:
            self.log({"event": "prewarm refused", "message": error.message})
            print("  the request that fills the cache was rejected; the batch goes on without it:", error.message)
            return
        except anthropic.APIError as error:
            self.stop_for(anthropic, error)
        usage = message.to_dict().get("usage")
        self.log({"event": "prewarm", "usage": usage, "cache_ttl": request["cache_ttl"]})

    def collect(self, anthropic, client, batch: dict, rows_by_id: dict) -> None:
        while True:
            try:
                status = client.messages.batches.retrieve(batch["id"])
            except anthropic.APIError as error:
                self.stop_for(anthropic, error)
            if status.processing_status == "ended":
                break
            counts = status.request_counts
            print(f"  batch {batch['id']}: {status.processing_status}, {counts.processing} of "
                  f"{len(batch['unit_ids'])} still being processed", flush=True)
            time.sleep(self.args.poll_seconds)
        try:
            results = list(client.messages.batches.results(batch["id"]))
        except anthropic.APIError as error:
            self.stop_for(anthropic, error)
        for entry in results:
            unit_id = entry.custom_id.rsplit("-a", 1)[0]
            attempt = batch["attempts"][unit_id]
            if self.path(unit_id, attempt).is_file():
                continue
            self.store(rows_by_id[unit_id], attempt, "batch", batch["id"], batch["requests"][unit_id],
                       entry.result.to_dict())
        for unit_id in batch["unit_ids"]:               # a request the batch gave no result for
            attempt = batch["attempts"][unit_id]
            if not self.path(unit_id, attempt).is_file():
                self.store(rows_by_id[unit_id], attempt, "batch", batch["id"], batch["requests"][unit_id],
                           {"type": "missing"})
        batch["collected"] = True
        self.save_state()

    def go(self, rows: list[dict], texts: dict, max_usd: float) -> None:
        anthropic, client = self.client()
        rows_by_id = {row["unit_id"]: row for row in rows}
        single = self.args.one_by_one
        while True:
            for batch in self.state["batches"]:
                if not batch["collected"]:
                    self.collect(anthropic, client, batch, rows_by_id)
            todo = [(row, attempt) for row in rows if (attempt := self.next_attempt(row["unit_id"]))]
            if not todo:
                break
            started = any(self.units_dir.glob("*.json"))
            size = 1 if single else (self.args.batch_size if started else self.args.first_batch)
            chunk = todo[:size]
            spent, predicted = self.spent(), self.predicted([row for row, _ in chunk], not single)
            if spent + predicted > max_usd:
                print(f"stopped before the next request: {spent:.2f} US dollars are spent, the next "
                      f"{len(chunk)} unit(s) may cost up to {predicted:.2f}, the cap is {max_usd:.2f}. "
                      f"{len(todo)} unit(s) are left.")
                self.log({"event": "stopped at the cap", "spent": spent, "predicted": predicted, "cap": max_usd})
                break
            if single:
                row, attempt = chunk[0]
                request, params = self.params(row, texts, attempt)
                try:
                    with client.messages.stream(**params) as stream:
                        result = {"type": "succeeded", "message": stream.get_final_message().to_dict()}
                except (anthropic.BadRequestError, anthropic.AuthenticationError, anthropic.PermissionDeniedError,
                        anthropic.NotFoundError, anthropic.RateLimitError, anthropic.APIConnectionError) as error:
                    self.stop_for(anthropic, error)
                except anthropic.APIStatusError as error:       # the provider failed; kept as this attempt
                    result = {"type": "errored", "error": {"type": type(error).__name__,
                                                           "status_code": error.status_code, "message": error.message}}
                record = self.store(row, attempt, "single", None, request, result)
                print(f"  {row['unit_id']} attempt {attempt}: {judge(record)}", flush=True)
                continue
            self.prewarm(anthropic, client)
            from anthropic.types.message_create_params import MessageCreateParamsNonStreaming
            from anthropic.types.messages.batch_create_params import Request
            requests, settings, attempts = [], {}, {}
            for row, attempt in chunk:
                request, params = self.params(row, texts, attempt)
                unit_id = row["unit_id"]
                settings[unit_id], attempts[unit_id] = request, attempt
                requests.append(Request(custom_id=f"{unit_id}-a{attempt}",
                                        params=MessageCreateParamsNonStreaming(**params)))
            try:
                created = client.messages.batches.create(requests=requests)
            except anthropic.APIError as error:
                self.stop_for(anthropic, error)
            self.state["batches"].append({"id": created.id, "submitted": now(), "collected": False,
                                          "unit_ids": [row["unit_id"] for row, _ in chunk],
                                          "attempts": attempts, "requests": settings})
            self.save_state()
            self.log({"event": "batch submitted", "batch_id": created.id, "units": len(chunk)})
            print(f"batch {created.id} submitted: {len(chunk)} unit(s); spent so far {spent:.2f} US dollars", flush=True)
        self.list_files()
        self.report()

    def report(self) -> None:
        records = self.records()
        verdicts = Counter()
        final = {}
        for record in records:
            if record["unit_id"] not in final or record["attempt"] > final[record["unit_id"]]["attempt"]:
                final[record["unit_id"]] = record
        for record in final.values():
            verdicts["ok" if judge(record) == "ok" else "not usable after its last attempt"] += 1
        usage = Counter()
        for record in records:
            for key, value in ((record["result"].get("message") or {}).get("usage") or {}).items():
                if isinstance(value, int):
                    usage[key] += value
        statements = 0
        for record in final.values():
            if judge(record) == "ok":
                statements += len(parse_reply(reply_text(record["result"]["message"]))[0]["statements"])
        name = self.folder.relative_to(REPO) if self.folder.is_relative_to(REPO) else self.folder
        print(f"{name}: {len(final)} unit(s) with a stored reply, "
              f"{dict(verdicts)}, {len(records) - len(final)} second attempt(s), {statements} drafted line(s)")
        print("  tokens:", ", ".join(f"{key} {value}" for key, value in sorted(usage.items())))
        read, written = usage.get("cache_read_input_tokens", 0), usage.get("cache_creation_input_tokens", 0)
        if read or written:
            print(f"  instruction read from the cache in {read / (read + written):.0%} of its tokens")
        print(f"  spent by the stored usage and the prices of run.json: {self.spent():.2f} US dollars")


# ---------------------------------------------------------------------------------------------- commands

def command_instruction(args) -> None:
    text = build_instruction()
    if args.write:
        Path(args.write).write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)
    print(f"instruction: {len(text.encode('utf-8'))} bytes, SHA-256 {sha256_bytes(text.encode('utf-8'))}",
          file=sys.stderr)


def command_plan(args) -> None:
    sample = Sample()
    rows = sample.held_out()
    sample.texts(rows)                                    # every file is there and has its hash
    prices = prices_for(args)
    instruction_bytes = len(build_instruction().encode("utf-8"))
    kinds = defaultdict(lambda: [0, 0])
    for row in rows:
        kinds[kind_of_source(row)][0] += 1
        kinds[kind_of_source(row)][1] += int(row["unit_bytes"])
    print(f"units of the run: {len(rows)} (held-out without the {len(sample.blind)} of the blind subset), "
          f"{sum(v[1] for v in kinds.values())} bytes; every unit file has the hash of the manifest")
    for kind, (number, size) in sorted(kinds.items(), key=lambda item: -item[1][1]):
        print(f"  {kind:45s} {number:4d} units {size:9d} bytes")
    print(f"instruction: {instruction_bytes} bytes")
    print(f"prices for {args.model}, US dollars per million tokens: input {prices['input']}, output "
          f"{prices['output']}, input read from the cache {prices['cache_read']}")
    print("estimates from sizes alone (assumptions in SCENARIOS); a trial replaces them:")
    for name, scenario in SCENARIOS.items():
        plain = estimate(rows, instruction_bytes, prices, scenario, True, False)
        cached = estimate(rows, instruction_bytes, prices, scenario, True, True)
        single = estimate(rows, instruction_bytes, prices, scenario, False, True)
        print(f"  {name:6s} unit text {plain['unit_tokens']:>8d} tokens, instruction "
              f"{plain['instruction_tokens_per_request']:>6d} tokens per request, written reply "
              f"{plain['reply_tokens']:>8d}, output with thinking {plain['output_tokens']:>8d} | batch "
              f"{cached['usd']:6.2f} to {plain['usd']:6.2f} US dollars (instruction cached to not cached), "
              f"one call at a time with the instruction cached {single['usd']:6.2f}")
    if args.measured:
        folder = DRAFTS / args.measured
        done = [json.loads(path.read_text(encoding="utf-8")) for path in sorted((folder / "units").glob("*.json"))]
        done = [record for record in done if judge(record) == "ok"]
        if not done:
            raise SystemExit(f"{folder} holds no usable reply")
        size = sum(int(sample.by_id[record["unit_id"]]["unit_bytes"]) for record in done)
        output = sum(record["result"]["message"]["usage"]["output_tokens"] for record in done)
        unit_bytes = sum(int(row["unit_bytes"]) for row in rows)
        scaled = output / size * unit_bytes
        for label, batch in (("batch", True), ("one call at a time", False)):
            low = (scaled * prices["output"] + unit_bytes / 3.0 * prices["input"]) / 1e6
            instruction = instruction_bytes / 3.0 * len(rows) / 1e6
            factor = BATCH_FACTOR if batch else 1.0
            print(f"  measured on {len(done)} unit(s) of {args.measured}: {output / size:.2f} output tokens per byte "
                  f"of unit text, which gives {scaled:,.0f} output tokens for the run; {label}: "
                  f"{(low + instruction * prices['cache_read']) * factor:.2f} to "
                  f"{(low + instruction * prices['input']) * factor:.2f} US dollars")


def command_trial_list(args) -> None:
    sample = Sample()
    rows = draw_trial(sample)
    sample.trial([row["unit_id"] for row in rows])
    text = trial_text(rows)
    if args.write:
        TRIAL_UNITS.write_text(text, encoding="utf-8")
        print("written:", TRIAL_UNITS.relative_to(REPO))
    elif not TRIAL_UNITS.is_file() or TRIAL_UNITS.read_text(encoding="utf-8") != text:
        raise SystemExit(f"{TRIAL_UNITS.relative_to(REPO)} is not what the rule gives; write it with --write")
    sys.stdout.write(text)


def ready() -> None:
    """The library and the key are there. Checked before a folder is made."""
    need_sdk()
    if not os.environ.get("ANTHROPIC_API_KEY"):
        raise SystemExit("ANTHROPIC_API_KEY is not set in the environment of this shell")


def command_trial(args) -> None:
    sample = Sample()
    path = Path(args.units) if args.units else TRIAL_UNITS
    unit_ids = [row["unit_id"] for row in read_rows(path)]
    rows = sample.trial(unit_ids)
    texts = sample.texts(rows)
    ready()
    run = Run(DRAFTS / args.out, "trial", args, build_instruction(), prices_for(args), sample)
    run.go(rows, texts, args.max_usd)


def command_run(args) -> None:
    sample = Sample()
    rows = sample.held_out(only=args.only.split(",") if args.only else None)
    texts = sample.texts(rows)                            # the guard: before any request
    ready()
    run = Run(DRAFTS / args.out, "run", args, build_instruction(), prices_for(args), sample)
    run.go(rows, texts, args.max_usd)


def command_status(args) -> None:
    folder = DRAFTS / args.out
    stored = json.loads((folder / "run.json").read_text(encoding="utf-8"))
    args.model, args.effort, args.max_tokens = stored["model"], stored["effort"], stored["max_tokens"]
    sample = Sample()
    run = Run(folder, stored["kind"], args, (folder / "instruction.txt").read_text(encoding="utf-8"),
              stored["prices_usd_per_million_tokens"], sample)
    waiting = [batch["id"] for batch in run.state["batches"] if not batch["collected"]]
    if waiting:
        print("batches not collected yet:", ", ".join(waiting))
    run.report()


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    commands = parser.add_subparsers(dest="command", required=True)

    def prices(sub):
        sub.add_argument("--price-in", type=float, help="US dollars per million input tokens")
        sub.add_argument("--price-out", type=float, help="US dollars per million output tokens")
        sub.add_argument("--price-cache-read", type=float, help="US dollars per million input tokens read from the cache")

    def requests(sub, cap_default):
        sub.add_argument("--model", required=True, help="the model id, as the provider names it")
        sub.add_argument("--effort", required=True, choices=EFFORTS, help="how deeply the model thinks")
        sub.add_argument("--out", required=True, help="name of the folder under benchmark/drafts/")
        sub.add_argument("--max-usd", type=float, required=cap_default is None, default=cap_default,
                         help="no further request is sent once the next one could pass this sum")
        sub.add_argument("--max-tokens", type=int, default=64000, help="cap on thinking and reply of one request")
        sub.add_argument("--max-tokens-ceiling", type=int, default=128000,
                         help="cap for the second attempt of a reply that was cut off")
        sub.add_argument("--one-by-one", action="store_true", help="one call at a time, not in batches")
        sub.add_argument("--batch-size", type=int, default=48)
        sub.add_argument("--first-batch", type=int, default=16, help="size of the first batch, which measures the cost")
        sub.add_argument("--cache-ttl", choices=("5m", "1h"), default="1h",
                         help="how long the provider keeps the instruction in its cache")
        sub.add_argument("--no-cache", action="store_true", help="do not ask for caching of the instruction")
        sub.add_argument("--no-prewarm", action="store_true",
                         help="do not fill the cache with one request before each batch")
        sub.add_argument("--poll-seconds", type=int, default=60)
        prices(sub)

    sub = commands.add_parser("instruction", help="print the instruction as the model gets it")
    sub.add_argument("--write", help="write it to this file instead")
    sub.set_defaults(run=command_instruction)

    sub = commands.add_parser("plan", help="counts, sizes and estimated cost, without any request")
    sub.add_argument("--model", required=True)
    sub.add_argument("--measured", help="name of a finished trial or run under benchmark/drafts/ to scale from")
    prices(sub)
    sub.set_defaults(run=command_plan)

    sub = commands.add_parser("trial-list", help="the trial units the rule gives; --write stores them")
    sub.add_argument("--write", action="store_true")
    sub.set_defaults(run=command_trial_list)

    sub = commands.add_parser("trial", help="draft units outside the sample")
    requests(sub, 5.0)
    sub.add_argument("--units", help="a CSV with a column unit_id; default: trial_units.csv")
    sub.set_defaults(run=command_trial)

    sub = commands.add_parser("run", help="draft the held-out units without the blind subset")
    requests(sub, None)
    sub.add_argument("--only", help="unit ids separated by commas: draft only these units of the run")
    sub.set_defaults(run=command_run)

    sub = commands.add_parser("status", help="what a trial or run has stored, without any request")
    sub.add_argument("--out", required=True)
    for name, value in (("no_cache", False), ("cache_ttl", "1h"), ("no_prewarm", True), ("one_by_one", False)):
        sub.set_defaults(**{name: value})
    sub.set_defaults(run=command_status, max_tokens_ceiling=128000, batch_size=48, first_batch=16, poll_seconds=60)

    args = parser.parse_args(argv)
    args.run(args)


if __name__ == "__main__":
    main()
