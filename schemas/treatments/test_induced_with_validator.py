"""What Thesis B's validator enforces from the declaration of an induced schema.

Skipped unless the validator can be imported:

    PYTHONPATH=../Graph-ETL-Pipeline-thesis-b/experiments/thesis-b python -m pytest schemas/treatments -q

The induction prompt tells the model: an undeclared type or relation is rejected, an undeclared
property is accepted, a declared constraint is enforced. The tests hold what the validator does of
this from a generated declaration. Seven of them recorded gaps on 23 November 2026 (validator commit
5d2c858, `test_gap_...`); Thesis B closed all seven with validator 0.3.0 (commit 2378e48, 25 November),
and the tests were turned round on 28 November. The table in README.md ("Rule 6") is the same list in
words.

The changes are written by hand in the shape the database tool hands over (dbtool/checker.py).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

validator_checker = pytest.importorskip("validator.checker", reason="Thesis B's validator is not on the Python path")

import derive  # noqa: E402
import render  # noqa: E402
from test_induced import reply_pg, reply_rdf, text  # noqa: E402

PERSON = {"person_id": "p1", "name": "Ann"}
XSD = "http://www.w3.org/2001/XMLSchema#"


class Lookup:
    def __init__(self, found: dict | None = None):
        self.found = found or {}

    def find(self, label, prop, value):
        return self.found.get((label, prop, value), [])

    def entity_exists(self, key):
        return 1


@pytest.fixture(scope="module")
def checker(tmp_path_factory):
    """A checker whose root holds the two induced realisations made of the invented replies."""
    root = tmp_path_factory.mktemp("root")
    here = root / "schemas" / "treatments"
    for arm, reply in (("pg", reply_pg()), ("rdf", reply_rdf())):
        folder = here / "S2-induced" / arm
        folder.mkdir(parents=True)
        (folder / derive.REPLY).write_text(text(reply), encoding="utf-8")
    assert derive.run(here) == 0
    found = validator_checker.Checker(root=root)
    assert found.declaration("S2-induced/pg").status == "draft" and not found.warnings
    return found


def node(key, labels, properties):
    return {"key": key, "labels": labels, "properties": properties, "change": "created", "changed_properties": {},
            "added_labels": [], "removed_labels": []}


def relationship(key, kind, start, end, properties=None):
    return {"key": key, "type": kind, "from": start, "to": end, "properties": properties or {}, "change": "created",
            "changed_properties": {}}


ENDS = {"1": {"labels": ["Person"], "properties": PERSON}, "2": {"labels": ["Team"], "properties": {"title": "t"}},
        "3": {"labels": ["Team"], "properties": {"title": "u"}}}


def rules(checker, arm="pg", nodes=(), relationships=(), lookup=None) -> list[str]:
    changes = {"cell_id": "c", "arm": arm, "realisation": f"S2-induced/{arm}", "unit_id": "u", "item_id": "i",
               "statement": "CREATE ...", "nodes": list(nodes), "relationships": list(relationships),
               "ends": ENDS if relationships else {}, "deleted": {"nodes": [], "relationships": []}}
    checker.observations.clear()
    return [fault["rule_id"] for fault in checker.check(changes, lookup or Lookup())]


def typed(value: str, datatype: str) -> dict:
    """A typed RDF value as the database tool hands it over."""
    return {"value": value, "datatype": datatype, "datatype_iri": XSD + datatype}


# --------------------------------------------------------------------------- enforced today

def test_the_validator_loads_everything_the_declaration_carries(checker):
    inventory = checker.declaration("S2-induced/pg").constraint_inventory()
    assert inventory["label_and_type"] == 3 and inventory["relationship_pattern_expanded"] == 4
    assert inventory["uniqueness"] == 3 and inventory["required_property"] == 4
    assert inventory["datatype"] == 10 and inventory["closed_value_list"] == 2


def test_a_write_inside_the_schema_passes(checker):
    assert rules(checker, nodes=[node("1", ["Person"], {**PERSON, "born": "1990-01-02", "level": 2})]) == []
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "1", "2", {"since": "2020-01-01"})]) == []
    assert rules(checker, "rdf", nodes=[node("https://d/p1", ["Person"], {"person_id": "p1", "born": typed("1990-01-02", "date")})]) == []


def test_an_undeclared_type_or_relation_is_rejected(checker):
    assert rules(checker, nodes=[node("1", ["Robot"], {"name": "x"})]) == ["TS-type"]
    assert rules(checker, relationships=[relationship("r", "LIKES", "1", "2")]) == ["TS-type"]
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "2", "1", {"since": "2020-01-01"})]) == ["TS-endpoint"]


def test_an_undeclared_property_is_accepted_and_counted(checker):
    assert rules(checker, nodes=[node("1", ["Person"], {**PERSON, "shoe_size": 43})]) == []
    assert [o["kind"] for o in checker.observations] == ["TS-property"]


def test_a_required_property_of_a_type_is_enforced(checker):
    assert rules(checker, nodes=[node("1", ["Person"], {"person_id": "p1"})]) == ["TS-required"]


def test_the_identifier_is_enforced_as_unique_and_as_the_identifying_value(checker):
    again = Lookup({("Person", "person_id", "p1"): ["1"]})
    assert rules(checker, nodes=[node("2", ["Person"], PERSON)], lookup=again) == ["TS-unique"]
    assert rules(checker, nodes=[node("1", ["Person"], PERSON), node("2", ["Person"], PERSON)]) == ["TS-unique"]
    assert rules(checker, nodes=[node("1", ["Project"], {"open": True})]) == ["CS1"]      # nothing that identifies it
    # Person.person_id is unique only by the rule of induced.py: the reply did not list it
    assert reply_pg()["node_types"][0]["unique"] == []


def test_a_value_outside_the_list_is_rejected(checker):
    assert rules(checker, nodes=[node("1", ["Person"], {**PERSON, "level": 9})]) == ["TS-valuelist"]
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "kind": "odd"})]) == ["TS-valuelist"]


def test_a_typed_value_of_another_datatype_is_rejected(checker):
    assert rules(checker, nodes=[node("1", ["Person"], {"person_id": 7, "name": "Ann"})]) == ["TS-datatype"]
    assert rules(checker, "rdf", nodes=[node("https://d/p1", ["Person"], {"person_id": "p1", "born": typed("5", "integer")})]) \
        == ["TS-datatype"]
    assert rules(checker, "rdf", nodes=[node("https://d/p1", ["Person"], {"person_id": "p1", "born": typed("1990-13-02", "date")})]) \
        == ["CS4"]


# --------------------------------------------------------------------------- enforced since validator 0.3.0

class Counts(Lookup):
    """A lookup that also says how many relationships of a type a node already has."""

    def __init__(self, already: int):
        super().__init__()
        self.already = already

    def relation_count(self, key, kind):
        return self.already


def test_a_value_that_arrives_as_text_is_read_against_the_declared_datatype(checker):
    """In the property graph every date arrives as text, so this is the only test a date gets there."""
    assert rules(checker, nodes=[node("1", ["Person"], {**PERSON, "born": "1990-01-02"})]) == []
    assert rules(checker, nodes=[node("1", ["Person"], {**PERSON, "born": "next week"})]) == ["TS-datatype"]
    assert rules(checker, nodes=[node("1", ["Project"], {"code": "c", "open": "perhaps"})]) == ["TS-datatype"]
    assert rules(checker, "rdf", nodes=[node("https://d/p1", ["Person"], {"person_id": "p1", "born": "soon"})]) == ["TS-datatype"]


def test_a_whole_number_is_a_decimal_and_a_quantity(checker):
    assert rules(checker, nodes=[node("1", ["Project"], {"code": "c", "score": 5})]) == []
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "budget": 5})]) == []
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "budget": "5 kg"})]) == []
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "budget": "heavy"})]) == ["TS-datatype"]


def test_at_most_one_is_enforced_with_the_count_the_tool_gives(checker):
    two = [relationship("r1", "LEADS", "1", "2"), relationship("r2", "LEADS", "1", "3")]
    assert rules(checker, relationships=two) == ["TS-cardinality", "TS-cardinality"]      # two in one write
    one = [relationship("r1", "LEADS", "1", "2")]
    assert rules(checker, relationships=one, lookup=Counts(0)) == []
    assert rules(checker, relationships=one, lookup=Counts(1)) == ["TS-cardinality"]      # one is there already
    # a lookup that cannot count leaves the rule undecided, and the write is kept
    assert rules(checker, relationships=one) == [] and checker.not_checkable() == ["TS-cardinality"]


def test_constraints_on_a_property_of_a_relationship_are_enforced(checker):
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "1", "2", {})]) == ["TS-required"]
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "1", "2", {"since": 5})]) == ["TS-datatype"]
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "1", "2",
                                                      {"since": "2020-01-01", "role": "boss"})]) == ["TS-valuelist"]
    assert rules(checker, relationships=[relationship("r", "MEMBER_OF", "1", "2",
                                                      {"since": "2020-01-01", "role": "lead"})]) == []


def test_in_rdf_a_typed_number_is_compared_with_a_list_of_numbers_by_its_value(checker):
    """The tool hands a typed value over in its written form ("2"); the list holds the number 2."""
    level = lambda written: node("https://d/p1", ["Person"], {"person_id": "p1", "level": typed(written, "integer")})
    assert rules(checker, "rdf", nodes=[level("2")]) == []
    assert rules(checker, "rdf", nodes=[level("9")]) == ["TS-valuelist"]


def test_a_property_with_several_values_is_checked_value_by_value(checker):
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "kind": ["core", "guest"]})]) == []
    assert rules(checker, nodes=[node("1", ["Team"], {"title": "t", "kind": ["core", "odd"]})]) == ["TS-valuelist"]


def test_the_declared_identifier_has_to_be_there_even_if_the_reply_did_not_mark_it_required(tmp_path):
    """Before validator 0.3.0 any unique property, or one called uid, id, key, name, title, label or code, served
    as the identifying value, and only `required` caught a missing identifier."""
    reply = reply_pg()
    for declared in reply["node_types"][0]["properties"]:
        if declared["name"] == "person_id":
            declared["required"] = False
    folder = tmp_path / "schemas" / "treatments" / "S2-induced" / "pg"
    folder.mkdir(parents=True)
    (folder / derive.REPLY).write_text(text(reply), encoding="utf-8")
    assert derive.run(tmp_path / "schemas" / "treatments") == 0
    loose = validator_checker.Checker(root=tmp_path)
    assert rules(loose, nodes=[node("1", ["Person"], {"name": "Ann"})]) == ["TS-required"]
    assert rules(loose, nodes=[node("1", ["Person"], PERSON)]) == []


def test_the_description_and_the_declaration_name_the_same_things(checker):
    decl = checker.declaration("S2-induced/pg")
    out = render.render(render.load("S2-induced/pg", checker.root / "schemas" / "treatments"))
    for label, node_type in decl.node_types.items():
        assert f"- {label}: " in out
        for name in node_type["properties"]:
            assert name in out
