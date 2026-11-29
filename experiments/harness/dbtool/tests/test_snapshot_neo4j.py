"""Snapshot, hash and restore of a property-graph cell, and the count the checker may ask for "at most one".

Against the development Neo4j of deploy/harness, like test_neo4j_cell.py.
"""
import gzip
import hashlib
import json
import urllib.error
import urllib.request

import pytest

from dbtool.neo4j_cell import line_of, parse_lines

# every kind of value a property can hold: text, whole and decimal numbers, a list, dates, times, a duration, a point
SITE = """CREATE (a:Site:Place {name: 'Depot', opened: date('2020-01-02'),
    seen: datetime('2026-06-02T03:04:05.5+02:00[Europe/Berlin]'), at: localdatetime('2026-01-02T03:04:05'),
    closes: localtime('17:00'), opens: time('08:00+01:00'), every: duration('P14D'),
    where: point({longitude: 8.68, latitude: 50.11}), days: [date('2026-01-05'), date('2026-01-19')],
    litres: 120, weight: 120.0, tags: ['a', 'b']})
CREATE (b:Bin {name: 'Blue bin'}) CREATE (c:Bin {name: 'Brown bin'})
CREATE (a)-[:OFFERS {since: date('2021-01-01'), share: 0.5}]->(b) CREATE (a)-[:OFFERS]->(c)"""


@pytest.fixture
def snap(cell, tmp_path):
    """The cell of conftest.py with a snapshot folder."""
    cell.snapshot_dir = tmp_path / "snapshots" / cell.cell_id
    yield cell
    cell.snapshot_dir = None


def records(cell, record_type):
    lines = [json.loads(line) for line in cell.log_path.read_text().splitlines()]
    return [line for line in lines if line["record_type"] == record_type]


def lines_of(cell, snapshot):
    return gzip.decompress((cell.snapshot_dir / snapshot["file"]).read_bytes()).decode("utf-8").splitlines()


def renamed(lines, id_map):
    """Snapshot lines with new element ids in the place of old ones."""
    name = lambda key: id_map.get(key, key)
    out = []
    for line in lines:
        entry = json.loads(line)
        entry["element_id"] = name(entry["element_id"])
        if entry["kind"] == "relationship":
            entry["start"], entry["end"] = name(entry["start"]), name(entry["end"])
        out.append(line_of(entry))
    return sorted(out)


def test_closing_a_unit_writes_the_graph_out_and_hashes_it(snap):
    assert snap.tool(SITE, passage="p")["status"] == "stored"
    snapshot = snap.close_unit()["snapshot"]
    data = gzip.decompress((snap.snapshot_dir / snapshot["file"]).read_bytes())
    assert hashlib.sha256(data).hexdigest() == snapshot["graph_sha256"]          # the hash is that of the unpacked file
    assert snapshot["graph_size"] == {"nodes": 3, "relationships": 2} and snapshot["bytes"] == len(data)
    assert snapshot["file"] == "000001-u0001.pg.jsonl.gz" and snapshot["unit_id"] == "u0001"
    nodes, relationships = parse_lines(data.decode("utf-8").splitlines())
    site = next(node for node in nodes.values() if "Site" in node["labels"])["properties"]
    assert next(node for node in nodes.values() if "Site" in node["labels"])["labels"] == ["Place", "Site"]
    assert site["opened"] == {"@type": "DATE", "value": "2020-01-02"}
    assert site["seen"] == {"@type": "ZONED DATETIME", "value": "2026-06-02T03:04:05.5+02:00[Europe/Berlin]"}
    assert site["at"] == {"@type": "LOCAL DATETIME", "value": "2026-01-02T03:04:05"}
    assert site["closes"] == {"@type": "LOCAL TIME", "value": "17:00:00"}
    assert site["opens"] == {"@type": "ZONED TIME", "value": "08:00:00+01:00"}
    assert site["every"] == {"@type": "DURATION", "value": "P14D"}
    assert site["where"] == {"@type": "POINT", "srid": 4326, "coordinates": [8.68, 50.11]}
    assert site["days"] == [{"@type": "DATE", "value": "2026-01-05"}, {"@type": "DATE", "value": "2026-01-19"}]
    assert site["tags"] == ["a", "b"] and site["name"] == "Depot"
    assert type(site["litres"]) is int and type(site["weight"]) is float       # 120 and 120.0 stay apart
    offers = sorted(relationships.values(), key=lambda rel: len(rel["properties"]))
    assert offers[1]["properties"] == {"share": 0.5, "since": {"@type": "DATE", "value": "2021-01-01"}}
    assert offers[1]["type"] == "OFFERS" and offers[1]["start"] in nodes and offers[1]["end"] in nodes
    # the record of the unit and the index name the same snapshot
    closed = records(snap, "unit_close")[-1]
    assert closed["graph_sha256"] == snapshot["graph_sha256"] and closed["snapshot"] == snapshot["file"]
    assert records(snap, "snapshot")[-1]["graph_size"] == {"nodes": 3, "relationships": 2}
    # the same graph gives the same hash and the same packed file
    again = snap.snapshot("again")
    assert again["graph_sha256"] == snapshot["graph_sha256"] and again["file"] == "000002-again.pg.jsonl.gz"
    assert (snap.snapshot_dir / again["file"]).read_bytes() == (snap.snapshot_dir / snapshot["file"]).read_bytes()
    index = [json.loads(line) for line in (snap.snapshot_dir / "index.jsonl").read_text().splitlines()]
    assert [entry["number"] for entry in index] == [1, 2] and index[1]["unit_id"] is None


def test_without_a_snapshot_folder_closing_a_unit_writes_nothing(cell):
    cell.tool("CREATE (:Bin {name: 'Blue bin'})")
    assert cell.close_unit() == {"snapshot": None, "fault": None}
    assert records(cell, "unit_close")[-1]["graph_sha256"] is None and not records(cell, "snapshot")
    with pytest.raises(RuntimeError, match="no snapshot folder"):
        cell.snapshot()


def test_a_restore_brings_back_what_a_unit_changed_and_proves_it(snap):
    snap.tool(SITE, passage="p")
    first = snap.close_unit()["snapshot"]
    before = lines_of(snap, first)
    snap.open_unit({"unit_id": "u0002", "run_id": "run-test"})
    snap.tool("MATCH (b:Bin {name: 'Blue bin'}) DETACH DELETE b")                 # a node and its relationship go
    snap.tool("MATCH (a:Site) REMOVE a:Place, a.every SET a.opened = date('1999-09-09'), a.extra = 1, a.litres = 120.0")
    snap.tool("MATCH (:Site)-[r:OFFERS]->(:Bin {name: 'Brown bin'}) SET r.share = 0.9")
    snap.tool("CREATE (:Bin {name: 'Grey bin'})<-[:OFFERS]-(:Site {name: 'Other'})")
    second = snap.close_unit()["snapshot"]
    assert second["graph_sha256"] != first["graph_sha256"] and second["graph_size"] == {"nodes": 4, "relationships": 2}

    answer = snap.restore(first["file"], void={"unit_id": "u0002", "attempt": 1, "reason": "test"})
    assert answer["verified"] and answer["target_sha256"] == first["graph_sha256"]
    assert answer["sha256_before"] == second["graph_sha256"]
    assert answer["deleted"] == {"nodes": 2, "relationships": 1}                  # what unit 2 created
    assert answer["created"] == {"nodes": 1, "relationships": 1}                  # what unit 2 deleted
    assert answer["set_back"] == {"nodes": 1, "relationships": 1}                 # what unit 2 changed
    nodes, relationships = parse_lines(before)
    blue = next(key for key, node in nodes.items() if node["properties"]["name"] == "Blue bin")
    to_blue = next(key for key, rel in relationships.items() if rel["end"] == blue)
    # only what had been deleted has a new element id; everything else is the element it was
    assert set(answer["id_map"]) == {blue, to_blue}
    after = lines_of(snap, answer["snapshot"])
    assert sorted(after) == renamed(before, answer["id_map"])
    assert answer["snapshot"]["file"] == "000003-restore.pg.jsonl.gz"
    record = records(snap, "restore")[-1]
    assert record["void"] == {"unit_id": "u0002", "attempt": 1, "reason": "test"} and record["id_map"] == answer["id_map"]
    # a second restore to the state the graph is in changes nothing
    again = snap.restore(answer["snapshot"]["file"])
    assert again["verified"] and again["id_map"] == {} and again["deleted"] == {"nodes": 0, "relationships": 0}
    assert again["snapshot"]["graph_sha256"] == answer["snapshot"]["graph_sha256"]


def test_a_restore_after_a_unit_that_deleted_nothing_gives_the_same_hash(snap):
    snap.tool(SITE, passage="p")
    first = snap.close_unit()["snapshot"]
    snap.open_unit({"unit_id": "u0002", "run_id": "run-test"})
    snap.tool("MATCH (a:Site) SET a:Open, a.where = point({x: 1, y: 2, z: 3}), a.days = [] CREATE (a)-[:OFFERS]->(:Bin {name: 'Grey bin'})")
    snap.close_unit()
    answer = snap.restore(first["file"])
    assert answer["verified"] and answer["id_map"] == {}
    assert answer["snapshot"]["graph_sha256"] == first["graph_sha256"]            # no element id changed: the same file


def test_a_restore_needs_a_closed_unit_a_known_file_and_an_unchanged_one(snap):
    snap.tool("CREATE (:Bin {name: 'Blue bin'})")
    with pytest.raises(RuntimeError, match="is open"):
        snap.restore("000001-u0001.pg.jsonl.gz")
    first = snap.close_unit()["snapshot"]
    with pytest.raises(RuntimeError, match="not a snapshot"):
        snap.restore("000009-nothing.pg.jsonl.gz")
    (snap.snapshot_dir / first["file"]).write_bytes(gzip.compress(b'{"element_id":"x","kind":"node","labels":[],"properties":{}}\n'))
    with pytest.raises(RuntimeError, match="does not have the hash"):
        snap.restore(first["file"])
    assert snap.store.size() == {"nodes": 1, "relationships": 0}


def test_a_unit_that_is_run_again_names_its_writes_apart(snap):
    assert snap.tool("CREATE (:Bin {name: 'Blue bin'})")["id"] == "u0001-w001"
    first = snap.close_unit()
    snap.open_unit({"unit_id": "u0001", "run_id": "run-test", "attempt": 2})
    assert snap.tool("CREATE (:Bin {name: 'Brown bin'})")["id"] == "u0001-a2-w001"
    snap.fault = "the harness had a fault"                                         # as after a write nobody checked
    closed = snap.close_unit()
    assert closed["fault"] == "the harness had a fault" and first["fault"] is None
    assert closed["snapshot"]["file"] == "000002-u0001-a2.pg.jsonl.gz" and closed["snapshot"]["unit_attempt"] == 2
    assert [record["unit_attempt"] for record in records(snap, "unit_open")] == [1, 2]
    assert records(snap, "unit_close")[-1]["fault"] == "the harness had a fault"


def test_snapshot_and_restore_over_http(service, snap):
    def call(method, path, body=None, key="test-key"):
        request = urllib.request.Request(service.address + path, method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={"Content-Type": "application/json", **({"X-Harness-Key": key} if key else {})})
        try:
            with urllib.request.urlopen(request) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as error:
            return error.code, json.loads(error.read())
    snap.close_unit()
    assert call("POST", "/cells/dev-pg/snapshot", {"reason": "pass_start"}, key=None)[0] == 403
    status, start = call("POST", "/cells/dev-pg/snapshot", {"reason": "pass_start"})
    assert status == 200 and start["snapshot"]["graph_size"] == {"nodes": 0, "relationships": 0}
    assert call("POST", "/cells/dev-pg/unit", {"unit_id": "u7", "run_id": "r"})[0] == 200
    call("POST", "/cells/dev-pg/tool", {"statement": "CREATE (:Bin {name: 'Blue bin'})"})
    status, answer = call("POST", "/cells/dev-pg/restore", {"file": start["snapshot"]["file"]})
    assert status == 500 and "is open" in answer["message"]
    status, closed = call("DELETE", "/cells/dev-pg/unit")
    assert status == 200 and closed["fault"] is None and closed["snapshot"]["graph_size"] == {"nodes": 1, "relationships": 0}
    assert call("POST", "/cells/dev-pg/restore", {"file": start["snapshot"]["file"]}, key=None)[0] == 403
    status, answer = call("POST", "/cells/dev-pg/restore", {"file": start["snapshot"]["file"],
                                                              "void": {"unit_id": "u7", "attempt": 1, "reason": "crash"}})
    assert status == 200 and answer["restore"]["verified"] and answer["restore"]["deleted"]["nodes"] == 1
    assert answer["restore"]["snapshot"]["graph_sha256"] == start["snapshot"]["graph_sha256"]
    assert snap.store.size() == {"nodes": 0, "relationships": 0}


def test_the_checker_can_ask_how_many_relationships_of_a_type_leave_a_node(cell):
    class Asks:
        def __init__(self):
            self.answers = []

        def check(self, changes, lookup):
            self.answers.append([lookup.relation_count(rel["from"], rel["type"])
                                 for rel in changes["relationships"] if rel["change"] == "created"])
            return []

    original, cell.checker = cell.checker, Asks()
    try:
        cell.tool("CREATE (p:Person {name: 'Ann'})-[:LEADS]->(:Team {name: 'A'}) CREATE (:Team {name: 'B'})")
        assert cell.checker.answers[-1] == [0]                       # the node is new: nothing before the statement
        cell.tool("MATCH (p:Person {name: 'Ann'})-[r:LEADS]->(:Team {name: 'A'}) MATCH (t:Team {name: 'B'}) "
                  "DELETE r CREATE (p)-[:LEADS]->(t)")
        assert cell.checker.answers[-1] == [0]                       # replaced in one statement: the one that goes is not counted
        cell.tool("MATCH (p:Person {name: 'Ann'}), (t:Team {name: 'A'}) CREATE (p)-[:LEADS]->(t) CREATE (p)-[:`MEMBER OF`]->(t)")
        assert sorted(cell.checker.answers[-1]) == [0, 1]            # one LEADS was there; no MEMBER OF
    finally:
        cell.checker = original
    ann = cell.store.find("Person", "name", "Ann")[0]
    assert cell.store.relation_count(ann, "LEADS") == 2 and cell.store.relation_count(ann, "MEMBER OF") == 1
    assert cell.store.relation_count(ann, "NOTHING") == 0 and cell.store.statement_deleted == set()


def test_values_json_has_no_form_for_come_back_as_they_were(snap):
    """Numbers that are not finite, written past the tool as the harness can; the snapshot names them and a
    restore gives them back."""
    snap.store.admin("CREATE (:Odd {name: 'odd', nothing: 0.0/0.0, up: 1.0/0.0, down: -1.0/0.0, mixed: [1.5, 0.0/0.0]})")
    first = snap.close_unit()["snapshot"]
    (line,) = lines_of(snap, first)
    odd = json.loads(line)["properties"]
    assert odd["nothing"] == {"@type": "FLOAT", "value": "NaN"} and odd["up"] == {"@type": "FLOAT", "value": "Infinity"}
    assert odd["down"] == {"@type": "FLOAT", "value": "-Infinity"} and odd["mixed"] == [1.5, {"@type": "FLOAT", "value": "NaN"}]
    assert "NaN" not in line.replace('"NaN"', "") and "Infinity" not in line.replace('Infinity"', "")   # valid JSON
    snap.store.admin("MATCH (n:Odd) SET n.nothing = 1.0, n.up = 2.0, n.mixed = [0.5] REMOVE n.down")
    answer = snap.restore(first["file"])
    assert answer["verified"] and answer["set_back"] == {"nodes": 1, "relationships": 0}
    assert answer["snapshot"]["graph_sha256"] == first["graph_sha256"]
