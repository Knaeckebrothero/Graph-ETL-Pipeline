#!/usr/bin/env python3
"""Tests of the drafting program that need no network and no key.

    python benchmark/drafting/test_guard.py

They prove the guard for the units that are coded by hand first, the rules of the trial, the cut of the
instruction, the form of a request, that a stored file is never written twice, that a failed request is run
exactly once more, and the stop at the spending cap. The provider is replaced by a stand-in that answers from
a table; any request the test does not expect fails it. No file of a unit of the blind subset is opened.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent))

import check_drafts
import draft_statements as d


def refused(action, *words) -> str:
    """The message of the SystemExit that `action` must raise."""
    try:
        action()
    except SystemExit as stop:
        message = str(stop)
        for word in words:
            assert word in message, f"{word!r} not in {message!r}"
        return message
    raise AssertionError("was not refused")


def arguments(**changes) -> argparse.Namespace:
    values = dict(model="claude-opus-5-5", effort="high", max_tokens=1000, max_tokens_ceiling=128000,
                  one_by_one=False, batch_size=2, first_batch=2, cache_ttl="1h", no_cache=False, no_prewarm=False,
                  poll_seconds=0, price_in=None, price_out=None, price_cache_read=None, max_usd=100.0)
    values.update(changes)
    return argparse.Namespace(**values)


# ------------------------------------------------------------------------------------------------ the guard

def test_the_list_of_the_run():
    sample = d.Sample()
    rows = sample.held_out()
    ids = {row["unit_id"] for row in rows}
    assert len(rows) == len(ids) == 384
    assert not ids & sample.blind and len(sample.blind) == 24
    assert all(row["bucket"] == "held-out" for row in rows)
    texts = sample.texts(rows)                       # opens the 384 files and compares every hash
    assert len(texts) == 384


def test_a_wrong_count_stops():
    sample = d.Sample()
    refused(lambda: sample.held_out(expected=383), "384", "Nothing is sent")
    with tempfile.TemporaryDirectory() as tmp:       # a manifest that lacks one unit of the run
        rows = d.read_rows(d.MANIFEST)
        victim = next(row["unit_id"] for row in rows if row["bucket"] == "held-out" and row["unit_id"] not in sample.blind)
        manifest, blind = Path(tmp) / "manifest.csv", Path(tmp) / "blind_subset.csv"
        with manifest.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(row for row in rows if row["unit_id"] != victim)
        refused(lambda: d.Sample(manifest=manifest), "another manifest")     # the subset names its manifest
        blind_rows = d.read_rows(d.BLIND)
        for row in blind_rows:
            row["manifest_sha256"] = d.sha256_bytes(manifest.read_bytes())
        with blind.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(blind_rows[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(blind_rows)
        refused(lambda: d.Sample(manifest=manifest, blind=blind).held_out(), "383")


def test_a_unit_of_the_blind_subset_is_refused():
    sample = d.Sample()
    one = sorted(sample.blind)[0]
    refused(lambda: sample.refuse_blind([one]), one, "coded by hand first")
    refused(lambda: sample.held_out(only=[one]), one)                    # named by hand
    refused(lambda: sample.trial([one]), one)
    slipped = d.Sample()
    slipped.blind = slipped.blind - {one}            # as if the list builder had let one through
    refused(lambda: slipped.held_out(), "385")
    with tempfile.TemporaryDirectory() as tmp:       # its file is not opened: the folder is empty, yet it says refused
        empty = d.Sample(units_dir=Path(tmp))
        refused(lambda: empty.text(empty.by_id[one]), "refused", "not opened")
        refused(lambda: empty.texts([empty.by_id[one]]), one)


def test_a_changed_unit_file_stops():
    sample = d.Sample()
    row = sample.held_out()[0]
    with tempfile.TemporaryDirectory() as tmp:
        changed = d.Sample(units_dir=Path(tmp))
        (Path(tmp) / f"{row['unit_id']}.txt").write_bytes((d.UNITS / f"{row['unit_id']}.txt").read_bytes() + b" ")
        refused(lambda: changed.text(row), "hash", "Nothing is sent")
        refused(lambda: changed.texts(sample.held_out()[1:3]), "missing")


def test_the_trial_takes_unselected_units_only():
    sample = d.Sample()
    held_out = sample.held_out()[0]["unit_id"]
    development = next(row["unit_id"] for row in sample.by_id.values() if row["bucket"] == "development")
    refused(lambda: sample.trial([held_out]), "held-out", "unselected only")
    refused(lambda: sample.trial([development]), "development")
    refused(lambda: sample.trial(["u000000000000"]), "not in the manifest")
    drawn = d.draw_trial(sample)
    assert d.TRIAL_UNITS.read_text(encoding="utf-8") == d.trial_text(drawn), "trial_units.csv is not what the rule gives"
    rows = sample.trial([row["unit_id"] for row in drawn])
    assert all(row["bucket"] == "unselected" for row in rows) and 10 <= len(rows) <= 14
    book = d.CODEBOOK.read_text(encoding="utf-8")
    assert not any(row["unit_id"] in book for row in rows)


# ---------------------------------------------------------------------------------- instruction and request

def test_the_instruction_is_cut_from_the_codebook():
    text = d.build_instruction()
    assert text == d.build_instruction()
    for heading in ("## 2. What one statement is", "## 3. Inside or outside the population", "## 4. The slots of a statement",
                    "## Annex A.", "## Annex B.", "## Reply form"):
        assert text.count(heading) == 1, heading
    for absent in ("\n## 1. ", "\n## 5. ", "\n## 6. ", "\n## 7. ", "\n## 8. ", "\n## 9. ", "\n## 10. ", "temperature"):
        assert absent not in text, absent
    assert text.index("## 2. ") < text.index("## Annex A.") < text.index("## Annex B.") < text.index("## Reply form")
    form = d.REPLY_FORM.read_text(encoding="utf-8")
    kinds_line = next(line for line in form.splitlines() if line.startswith("- `kind`"))
    assert tuple(re.findall(r"`([a-z-]+)`", kinds_line))[1:16] == d.KINDS + ("other",)
    scope_line = next(line for line in form.splitlines() if line.startswith("- `scope`"))
    assert tuple(re.findall(r"`([^`]+)`", scope_line))[1:] == d.SCOPES
    table = re.findall(r"^\| \d+ +\| `([a-z-]+)`", d.CODEBOOK.read_text(encoding="utf-8"), flags=re.M)
    assert tuple(table) == d.KINDS, "the kinds of the program are not the kind table of the codebook"
    for slot in d.INSIDE_SLOTS:
        assert f'"{slot}"' in form, slot


def test_the_request():
    params = d.build_params("some-model", "INSTRUCTION", "UNIT TEXT\n", 64000, "high", "1h")
    assert set(params) == {"model", "max_tokens", "system", "messages", "thinking", "output_config"}
    assert params["system"] == [{"type": "text", "text": "INSTRUCTION", "cache_control": {"type": "ephemeral", "ttl": "1h"}}]
    assert params["messages"] == [{"role": "user", "content": "UNIT TEXT\n"}]      # the unit and nothing else
    assert params["thinking"] == {"type": "adaptive"} and params["output_config"] == {"effort": "high"}
    assert d.build_params("m", "I", "U", 1, "low", "5m")["system"][0]["cache_control"] == {"type": "ephemeral"}
    assert "cache_control" not in d.build_params("m", "I", "U", 1, "low", None)["system"][0]


def test_cost_from_usage():
    prices = d.PRICES["claude-opus-5-5"]
    usage = {"input_tokens": 1_000_000, "cache_creation_input_tokens": 1_000_000, "cache_read_input_tokens": 1_000_000,
             "output_tokens": 1_000_000}
    assert abs(d.cost_of(usage, prices, "1h", False) - (4 + 8 + 0.2 + 20)) < 1e-9
    assert abs(d.cost_of(usage, prices, "5m", True) - (4 + 5 + 0.2 + 20) / 2) < 1e-9
    assert d.cost_of(None, prices, None, True) == 0.0


# ------------------------------------------------------------------------------------- a run without network

class StandIn:
    """Answers like the provider's library, from a table of replies per unit and attempt."""

    def __init__(self, replies):
        self.replies, self.batches, self.prewarms, self.requests = replies, {}, [], []
        self.messages = SimpleNamespace(create=self.create, stream=self.forbidden,
                                        batches=SimpleNamespace(create=self.batch_create, retrieve=self.batch_retrieve,
                                                                results=self.batch_results))

    def forbidden(self, **_):
        raise AssertionError("a request the test does not expect")

    def create(self, **params):                      # the request that fills the cache
        assert params["max_tokens"] == 0 and params["messages"] == [{"role": "user", "content": "warmup"}]
        self.prewarms.append(params)
        return SimpleNamespace(to_dict=lambda: {"usage": {"input_tokens": 3, "cache_creation_input_tokens": 28000,
                                                          "cache_read_input_tokens": 0, "output_tokens": 0}})

    def batch_create(self, requests):
        requests = list(requests)
        for request in requests:
            assert set(request["params"]) == {"model", "max_tokens", "system", "messages", "thinking", "output_config"}
        self.requests += requests
        name = f"batch_{len(self.batches) + 1}"
        self.batches[name] = requests
        return SimpleNamespace(id=name)

    def batch_retrieve(self, name):
        return SimpleNamespace(processing_status="ended", request_counts=SimpleNamespace(processing=0))

    def batch_results(self, name):
        for request in self.batches[name]:
            result = self.replies[request["custom_id"]](request["params"])
            yield SimpleNamespace(custom_id=request["custom_id"], result=SimpleNamespace(to_dict=lambda r=result: r))


def message(text, stop_reason="end_turn"):
    return {"type": "succeeded", "message": {
        "id": "msg_test", "type": "message", "role": "assistant", "model": "model-as-returned",
        "content": [{"type": "thinking", "thinking": "", "signature": "s"}, {"type": "text", "text": text}],
        "stop_reason": stop_reason,
        "usage": {"input_tokens": 400, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 28000,
                  "output_tokens": 900}}}


def good_reply(params, **changes):
    unit = params["messages"][0]["content"]
    line = next(line for line in unit.partition("\n---\n")[2].splitlines()[1:] if line.strip())
    statement = {"inside": True, "anchor": line[:40], "sentence": "In München …", "subject": "a", "predicate": "ist",
                 "object": "b", "scope": "09162000", "modality": None, "condition": None, "valid_from": None,
                 "valid_until": None, "priority": None, "kind": "duty", "second_kind": None, "note": None}
    statement.update(changes)
    return json.dumps({"statements": [statement, {"inside": False, "anchor": line[:40], "sentence": "…"}],
                       "unit_note": None}, ensure_ascii=False)


def test_a_run_with_a_stand_in_for_the_provider():
    anthropic = d.need_sdk()
    sample = d.Sample()
    rows = sample.trial([row["unit_id"] for row in d.read_rows(d.TRIAL_UNITS)][6:10])     # two code rows, two products
    a, b, c, e = (row["unit_id"] for row in rows)
    texts = sample.texts(rows)
    replies = {
        f"{a}-a1": lambda p: message(good_reply(p)),
        f"{b}-a1": lambda p: message("Here are the statements: none."),                  # not the reply form
        f"{b}-a2": lambda p: message(good_reply(p, scope="Frankfurt", anchor="words that are not in the unit")),
        f"{c}-a1": lambda p: message(good_reply(p)[:50], stop_reason="max_tokens"),        # cut off
        f"{c}-a2": lambda p: message("```json\n" + good_reply(p) + "\n```"),
        f"{e}-a1": lambda p: {"type": "errored", "error": {"type": "error", "error": {"type": "api_error", "message": "x"}}},
        f"{e}-a2": lambda p: message(good_reply(p), stop_reason="refusal"),
    }
    os.environ["ANTHROPIC_API_KEY"] = secret = "sk-test-THIS-MUST-NOT-BE-STORED"
    with tempfile.TemporaryDirectory() as tmp:
        folder = Path(tmp) / "trial"
        stand_in = StandIn(replies)
        run = d.Run(folder, "trial", arguments(), d.build_instruction(), d.PRICES["claude-opus-5-5"], sample)
        run.client = lambda: (anthropic, stand_in)
        out = io.StringIO()
        sys.stdout, keep = out, sys.stdout
        try:
            run.go(rows, texts, 100.0)
        finally:
            sys.stdout = keep
        names = sorted(path.name for path in (folder / "units").iterdir())
        assert names == sorted([f"{a}.json", f"{b}.json", f"{b}.attempt2.json", f"{c}.json", f"{c}.attempt2.json",
                                f"{e}.json", f"{e}.attempt2.json"]), names
        sent = [request["custom_id"] for request in stand_in.requests]
        assert sorted(sent) == sorted([f"{a}-a1", f"{b}-a1", f"{c}-a1", f"{e}-a1", f"{b}-a2", f"{c}-a2", f"{e}-a2"]), sent
        assert len(sent) == len(set(sent))            # each failure once more, and no third attempt
        second = {request["custom_id"]: request["params"] for request in stand_in.requests}
        assert second[f"{c}-a2"]["max_tokens"] == 2000 and second[f"{b}-a2"]["max_tokens"] == 1000
        assert len(stand_in.prewarms) == len(stand_in.batches) == 4      # batches of two
        stored = json.loads((folder / "units" / f"{a}.json").read_text(encoding="utf-8"))
        assert stored["result"]["message"]["model"] == "model-as-returned" and stored["mode"] == "batch"
        assert stored["request"] == {"model": "claude-opus-5-5", "max_tokens": 1000, "effort": "high",
                                     "thinking": "adaptive", "cache_ttl": "1h"}
        assert stored["unit_sha256"] == sample.by_id[a]["unit_sha256"]
        assert stored["instruction_sha256"] == d.sha256_bytes((folder / "instruction.txt").read_bytes())
        assert stored["result"]["message"]["usage"]["output_tokens"] == 900
        try:                                          # a stored file is never written again
            run.store(rows[0], 1, "batch", "batch_x", stored["request"], stored["result"])
        except FileExistsError:
            pass
        else:
            raise AssertionError("a stored file was written twice")
        assert all(batch["collected"] for batch in run.state["batches"])
        spent = run.spent()
        assert spent > 0 and "spent by the stored usage" in out.getvalue()
        for path in folder.rglob("*"):
            if path.is_file():
                assert secret not in path.read_text(encoding="utf-8"), path
        assert secret not in out.getvalue()

        again = StandIn({})                           # everything is stored: starting again sends nothing
        run = d.Run(folder, "trial", arguments(), d.build_instruction(), d.PRICES["claude-opus-5-5"], sample)
        run.client = lambda: (anthropic, again)
        sys.stdout = io.StringIO()
        try:
            run.go(rows, texts, 100.0)
        finally:
            sys.stdout = keep
        assert not again.requests and not again.prewarms
        refused(lambda: d.Run(folder, "trial", arguments(effort="low"), d.build_instruction(),
                              d.PRICES["claude-opus-5-5"], sample), "other settings")

        findings, summary = check_drafts.check_folder(folder, sample)
        found = {(f["unit_id"], f["finding"]) for f in findings}
        assert (b, "the anchor does not stand in the unit") in found
        assert (b, "a value that is not on its list") in found
        assert (c, "the reply came in a code fence") in found
        assert (e, "no usable reply after the last attempt") in found
        assert not any(unit == a for unit, _ in found), [f for f in findings if f["unit_id"] == a]
        assert summary["drafted_lines"] == 6 and summary["inside"] == 3
        (folder / "units" / f"{a}.json").write_text("{}", encoding="utf-8")
        refused(lambda: check_drafts.check_folder(folder, sample), "not the file the list of the run records")


def test_the_cap_stops_before_a_request():
    anthropic = d.need_sdk()
    sample = d.Sample()
    rows = sample.trial([row["unit_id"] for row in d.read_rows(d.TRIAL_UNITS)][:3])
    texts = sample.texts(rows)
    with tempfile.TemporaryDirectory() as tmp:
        stand_in = StandIn({})
        run = d.Run(Path(tmp) / "trial", "trial", arguments(), d.build_instruction(), d.PRICES["claude-opus-5-5"], sample)
        run.client = lambda: (anthropic, stand_in)
        out = io.StringIO()
        sys.stdout, keep = out, sys.stdout
        try:
            run.go(rows, texts, 0.01)
        finally:
            sys.stdout = keep
        assert "stopped before the next request" in out.getvalue()
        assert not stand_in.requests and not stand_in.prewarms and not list((Path(tmp) / "trial" / "units").iterdir())


def test_no_key_no_request():
    sample = d.Sample()
    rows = sample.trial([d.read_rows(d.TRIAL_UNITS)[0]["unit_id"]])
    saved = os.environ.pop("ANTHROPIC_API_KEY", None)
    try:
        with tempfile.TemporaryDirectory() as tmp:
            run = d.Run(Path(tmp) / "trial", "trial", arguments(), d.build_instruction(), d.PRICES["claude-opus-5-5"], sample)
            refused(lambda: run.go(rows, sample.texts(rows), 5.0), "ANTHROPIC_API_KEY is not set")
    finally:
        if saved is not None:
            os.environ["ANTHROPIC_API_KEY"] = saved


def test_the_workspace_is_named_only_when_given():
    sample = d.Sample()
    saved = {name: os.environ.pop(name, None) for name in ("ANTHROPIC_API_KEY", "ANTHROPIC_WORKSPACE_ID")}
    os.environ["ANTHROPIC_API_KEY"] = "sk-test-THIS-MUST-NOT-BE-STORED"
    try:
        with tempfile.TemporaryDirectory() as tmp:
            run = d.Run(Path(tmp) / "trial", "trial", arguments(), d.build_instruction(), d.PRICES["claude-opus-5-5"], sample)
            assert "anthropic-workspace-id" not in run.client()[1].default_headers
            os.environ["ANTHROPIC_WORKSPACE_ID"] = "wrkspc_TEST-NOT-STORED"
            assert run.client()[1].default_headers["anthropic-workspace-id"] == "wrkspc_TEST-NOT-STORED"
            everything = "".join(path.read_text(encoding="utf-8") for path in Path(tmp).rglob("*") if path.is_file())
            assert "wrkspc_TEST-NOT-STORED" not in everything and "sk-test" not in everything
    finally:
        for name, value in saved.items():
            os.environ.pop(name, None)
            if value is not None:
                os.environ[name] = value


if __name__ == "__main__":
    tests = [value for name, value in sorted(globals().items()) if name.startswith("test_") and callable(value)]
    for test in tests:
        test()
        print("passed:", test.__name__.removeprefix("test_").replace("_", " "))
    print(f"{len(tests)} tests passed, no request was sent")
