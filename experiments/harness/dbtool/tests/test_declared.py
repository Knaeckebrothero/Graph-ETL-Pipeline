import json
from pathlib import Path

from conftest import HERE

from dbtool.declared import identifying_properties

TREATMENTS = HERE.parents[3] / "schemas" / "treatments"


def declared(realisation: str) -> dict:
    return json.loads((TREATMENTS / realisation / "declaration.json").read_text(encoding="utf-8"))


def test_raw_triples_identify_an_entity_by_its_name_and_an_assertion_by_nothing():
    assert identifying_properties(declared("S1-raw-triples/pg")) == {"Entity": ["name"]}


def test_a_hand_made_schema_identifies_by_its_unique_properties():
    found = identifying_properties(declared("S4-curated/pg"))
    assert found["WasteItem"] == ["name", "uid"] and found["AVVCode"] == ["code"]
    assert "Location" not in found                      # no unique property: never a repeat


def test_an_induced_schema_identifies_by_its_declared_identifier():
    assert identifying_properties({"node_types": [{"name": "Fee", "identifier": "fee_id", "unique": ["fee_id", "label"]},
                                                  {"name": "Note"}]}) == {"Fee": ["fee_id"]}
