"""Snapshot, hash and restore of an RDF cell, and the count the checker may ask for "at most one".

Against the development Fuseki of deploy/harness, like test_fuseki_cell.py.
"""
import gzip
import hashlib
import json
import urllib.error
import urllib.request

import pytest

from conftest import in_step

P = ("PREFIX : <https://fessi.example/schema/s4#> PREFIX d: <https://fessi.example/data/> "
     "PREFIX xsd: <http://www.w3.org/2001/XMLSchema#> PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>\n")
D = "https://fessi.example/data/"
S4 = "https://fessi.example/schema/s4#"
# a number the store keeps by value, text with a language and a line break, a value on a relationship (a blank node)
PRODUCT = P + """INSERT DATA {
  d:p-1 a :Product ; :uid "p-1" ; :weight 2.50 ; rdfs:label "Farbdose\\nklein"@de .
  d:pc-1 a :PackagingComponent ; :uid "pc-1" .
  d:p-1 :HAS_COMPONENT d:pc-1 {| :qty 2 |} . }"""


@pytest.fixture
def snap(rdf, tmp_path):
    """The cell of conftest.py with a snapshot folder."""
    rdf.snapshot_dir = tmp_path / "snapshots" / rdf.cell_id
    yield rdf
    rdf.snapshot_dir = None


def records(cell, record_type):
    lines = [json.loads(line) for line in cell.log_path.read_text().splitlines()]
    return [line for line in lines if line["record_type"] == record_type]


def lines_of(cell, snapshot):
    return gzip.decompress((cell.snapshot_dir / snapshot["file"]).read_bytes()).decode("utf-8").splitlines()


def graph(cell):
    """Every triple of the store, as the store writes it."""
    return sorted(row["triple"] for row in cell.store.admin("CONSTRUCT { ?s ?p ?o } WHERE { ?s ?p ?o }"))


def test_closing_a_unit_writes_the_graph_out_and_hashes_it(snap):
    assert snap.tool(PRODUCT, passage="p")["status"] == "stored"
    snapshot = snap.close_unit()["snapshot"]
    data = gzip.decompress((snap.snapshot_dir / snapshot["file"]).read_bytes())
    assert hashlib.sha256(data).hexdigest() == snapshot["graph_sha256"]          # the hash is that of the unpacked file
    lines = data.decode("utf-8").splitlines()
    assert lines == sorted(lines) and len(lines) == snapshot["graph_size"]["triples"] == snap.store.counts()[0] == 9
    assert snapshot["file"] == "000001-u0001.nt.gz"
    assert f'<{D}p-1> <{S4}weight> "2.5"^^<http://www.w3.org/2001/XMLSchema#decimal> .' in lines      # the value, not its spelling
    assert f'<{D}p-1> <http://www.w3.org/2000/01/rdf-schema#label> "Farbdose\\nklein"@de .' in lines      # the line break as N-Triples writes it
    (reifies,) = [line for line in lines if "22-rdf-syntax-ns#reifies>" in line]
    assert reifies.startswith("_:") and reifies.endswith(f"<<( <{D}p-1> <{S4}HAS_COMPONENT> <{D}pc-1> )>> .")
    # the lines are the triples the record of the unit names
    (attempt,) = records(snap, "insert_attempt")
    assert sorted(attempt["changes"]["triples"]["added"]) == lines
    closed = records(snap, "unit_close")[-1]
    assert closed["graph_sha256"] == snapshot["graph_sha256"] and closed["snapshot"] == snapshot["file"]
    again = snap.snapshot("again")                                                # the same graph: the same hash and file
    assert again["graph_sha256"] == snapshot["graph_sha256"]
    assert (snap.snapshot_dir / again["file"]).read_bytes() == (snap.snapshot_dir / snapshot["file"]).read_bytes()


def test_a_restore_brings_back_what_a_unit_changed_blank_nodes_included(snap):
    snap.tool(PRODUCT, passage="p")
    first = snap.close_unit()["snapshot"]
    before = graph(snap)
    snap.open_unit({"unit_id": "u0002", "run_id": "run-test"})
    snap.warn_deleted = 1000
    assert snap.tool(P + "DELETE WHERE { ?s ?p ?o }")["status"] == "stored"       # everything goes, the blank node too
    assert snap.tool(P + 'INSERT DATA { d:p-1 a :Product ; :uid "p-1" ; :weight 9 . d:x a :WasteItem ; :name "Jar" }')["status"] == "stored"
    second = snap.close_unit()["snapshot"]
    assert second["graph_sha256"] != first["graph_sha256"] and second["graph_size"] == {"triples": 5}

    answer = snap.restore(first["file"], void={"unit_id": "u0002", "attempt": 1, "reason": "test"})
    assert answer["verified"] and answer["id_map"] == {}
    assert answer["deleted"] == {"triples": 3} and answer["created"] == {"triples": 7}     # two triples were in both
    assert answer["sha256_before"] == second["graph_sha256"]
    assert answer["snapshot"]["graph_sha256"] == first["graph_sha256"]            # a triple has no id: the very same graph
    assert graph(snap) == before and in_step(snap)                                # as the store writes it, blank node label and all
    assert records(snap, "restore")[-1]["void"]["unit_id"] == "u0002"
    # the tool goes on from there: the value on the relationship is back and can be read
    snap.open_unit({"unit_id": "u0002", "run_id": "run-test", "attempt": 2})
    assert snap.tool(P + "SELECT ?q { d:p-1 :HAS_COMPONENT d:pc-1 {| :qty ?q |} }")["rows"] == [{"q": 2}]
    answer = snap.tool(P + 'INSERT DATA { d:x a :WasteItem ; :name "Jar" }')
    assert answer["status"] == "stored" and answer["id"] == "u0002-a2-w001"


def test_a_restore_to_the_state_the_graph_is_in_changes_nothing(snap):
    snap.tool(PRODUCT, passage="p")
    first = snap.close_unit()["snapshot"]
    size = snap.store.log_path.stat().st_size
    answer = snap.restore(first["file"])
    assert answer["verified"] and answer["deleted"] == {"triples": 0} and answer["created"] == {"triples": 0}
    assert snap.store.log_path.stat().st_size == size and in_step(snap)           # no patch was sent
    with pytest.raises(RuntimeError, match="not a snapshot"):
        snap.restore("000009-nothing.nt.gz")


def test_snapshot_and_restore_over_http(rdf_service, snap):
    def call(method, path, body=None, key="test-key"):
        request = urllib.request.Request(rdf_service.address + path, method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={"Content-Type": "application/json", **({"X-Harness-Key": key} if key else {})})
        try:
            with urllib.request.urlopen(request) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())
    snap.close_unit()
    assert call("POST", "/cells/dev-rdf/snapshot", {"reason": "pass_start"}, key=None)[0] == 403
    status, start = call("POST", "/cells/dev-rdf/snapshot", {"reason": "pass_start"})
    assert status == 200 and start["snapshot"]["graph_size"] == {"triples": 0}
    assert start["snapshot"]["graph_sha256"] == hashlib.sha256(b"").hexdigest()   # the empty graph is the empty file
    assert call("POST", "/cells/dev-rdf/unit", {"unit_id": "u7", "run_id": "r"})[0] == 200
    call("POST", "/cells/dev-rdf/tool", {"statement": PRODUCT})
    status, closed = call("DELETE", "/cells/dev-rdf/unit")
    assert status == 200 and closed["fault"] is None and closed["snapshot"]["graph_size"] == {"triples": 9}
    status, answer = call("POST", "/cells/dev-rdf/restore", {"file": start["snapshot"]["file"],
                                                               "void": {"unit_id": "u7", "attempt": 1, "reason": "crash"}})
    assert status == 200 and answer["restore"]["verified"] and answer["restore"]["deleted"] == {"triples": 9}
    assert answer["restore"]["snapshot"]["graph_sha256"] == start["snapshot"]["graph_sha256"]
    assert snap.store.counts() == (0, 0) and in_step(snap)


def test_the_checker_can_ask_how_many_relations_of_a_kind_leave_a_node(rdf):
    class Asks:
        def __init__(self):
            self.answers = []

        def check(self, changes, lookup):
            self.answers.append([lookup.relation_count(rel["from"], rel["type"])
                                 for rel in changes["relationships"] if rel["change"] == "created"])
            return []

    original, rdf.checker = rdf.checker, Asks()
    try:
        rdf.tool(P + 'INSERT DATA { d:ann a :Person ; :name "Ann" . d:a a :Team ; :name "A" . d:b a :Team ; :name "B" . d:ann :LEADS d:a }')
        assert rdf.checker.answers[-1] == [0]                        # nothing before the statement
        rdf.tool(P + "DELETE DATA { d:ann :LEADS d:a } ; INSERT DATA { d:ann :LEADS d:b }")
        assert rdf.checker.answers[-1] == [0]                        # replaced in one statement: the one that goes is not counted
        rdf.tool(P + 'INSERT DATA { d:ann :LEADS "nobody" }')        # text under the same name is a value, not a relation
        rdf.tool(P + "INSERT DATA { d:ann :LEADS d:a ; :MEMBER_OF d:a }")
        assert sorted(rdf.checker.answers[-1]) == [0, 1]             # one LEADS was there; no MEMBER_OF
    finally:
        rdf.checker = original
    assert rdf.store.relation_count(D + "ann", "LEADS") == 2 and rdf.store.relation_count(D + "ann", S4 + "MEMBER_OF") == 1
    assert rdf.store.relation_count(D + "ann", "NOTHING") == 0 and rdf.store.relation_count(D + "nobody", "LEADS") == 0
