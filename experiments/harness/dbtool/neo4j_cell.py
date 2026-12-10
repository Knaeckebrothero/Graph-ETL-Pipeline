"""The property-graph side: Neo4j runs the statement, and a commit hook hands the
tool what the transaction changed before the store commits it.

The hook is an APOC trigger in the phase `before`. It posts the created, changed
and deleted elements to the tool; when the tool answers "reject", the trigger
raises and Neo4j undoes the whole transaction. The store therefore checks every
write, whichever way it arrives; a write that did not come through the tool
carries no token and is rejected.

Needs `apoc.trigger.enabled=true` (see deploy/harness/podman-compose.yml).
"""

from __future__ import annotations

import base64
import json
import math
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from neo4j import GraphDatabase
from neo4j.exceptions import Neo4jError
from neo4j.graph import Node, Path as GraphPath, Relationship
from neo4j.spatial import Point

from .declared import identifying_properties  # noqa: F401  (offered here too)

TOKEN_KEY = "dbtool"

# What the trigger sends. Trigger statements take no parameters of their own,
# so the address and the key are written into the text.
HOOK = """
WITH apoc.convert.toJson({
  meta: $metaData,
  createdNodes: [n IN $createdNodes | {id: elementId(n), labels: labels(n), props: properties(n)}],
  createdRelationships: [r IN $createdRelationships | {id: elementId(r), type: type(r),
      from: elementId(startNode(r)), to: elementId(endNode(r)), props: properties(r)}],
  ends: [r IN $createdRelationships | [
      {id: elementId(startNode(r)), labels: labels(startNode(r)), props: properties(startNode(r))},
      {id: elementId(endNode(r)), labels: labels(endNode(r)), props: properties(endNode(r))}]],
  deletedNodes: [n IN $deletedNodes | elementId(n)],
  deletedRelationships: [r IN $deletedRelationships | elementId(r)],
  assignedNodeProperties: [k IN keys($assignedNodeProperties) | {key: k,
      changes: [c IN $assignedNodeProperties[k] | {id: elementId(c.node), labels: labels(c.node),
                props: properties(c.node), old: c.old, new: c.new}]}],
  removedNodeProperties: [k IN keys($removedNodeProperties) | {key: k,
      changes: [c IN $removedNodeProperties[k] | {id: elementId(c.node), old: c.old}]}],
  assignedRelationshipProperties: [k IN keys($assignedRelationshipProperties) | {key: k,
      changes: [c IN $assignedRelationshipProperties[k] | {id: elementId(c.relationship),
                type: type(c.relationship), from: elementId(startNode(c.relationship)),
                to: elementId(endNode(c.relationship)), props: properties(c.relationship),
                fromNode: {id: elementId(startNode(c.relationship)), labels: labels(startNode(c.relationship)),
                           props: properties(startNode(c.relationship))},
                toNode: {id: elementId(endNode(c.relationship)), labels: labels(endNode(c.relationship)),
                         props: properties(endNode(c.relationship))},
                old: c.old, new: c.new}]}],
  removedRelationshipProperties: [k IN keys($removedRelationshipProperties) | {key: k,
      changes: [c IN $removedRelationshipProperties[k] | {id: elementId(c.relationship), old: c.old}]}],
  assignedLabels: [k IN keys($assignedLabels) | {label: k,
      nodes: [n IN $assignedLabels[k] | {id: elementId(n), labels: labels(n), props: properties(n)}]}],
  removedLabels: [k IN keys($removedLabels) | {label: k, nodes: [n IN $removedLabels[k] | elementId(n)]}]
}) AS payload
CALL apoc.load.jsonParams('__URL__', {method: 'POST', `Content-Type`: 'application/json', `X-Harness-Key`: '__KEY__'}, payload)
YIELD value
CALL apoc.util.validate(value.reject, '%s', [value.message])
RETURN 1
"""


def changes_from_hook(payload: dict) -> dict:
    """The trigger's lists, merged into one entry per node and per relationship."""
    nodes: dict[str, dict] = {}
    relationships: dict[str, dict] = {}
    ends: dict[str, dict] = {}

    def node(entry: dict, change: str) -> dict:
        item = nodes.setdefault(entry["id"], {"key": entry["id"], "change": change, "changed_properties": {},
                                              "added_labels": [], "removed_labels": []})
        item["labels"], item["properties"] = entry.get("labels", []), entry.get("props", {})
        return item

    def end(entry: dict) -> None:
        ends[entry["id"]] = {"labels": entry.get("labels", []), "properties": entry.get("props", {})}

    deleted_nodes = set(payload.get("deletedNodes", []))
    deleted_relationships = set(payload.get("deletedRelationships", []))
    # what a statement creates and removes again was never in the graph: it is neither created nor deleted
    passing_nodes = {entry["id"] for entry in payload.get("createdNodes", [])} & deleted_nodes
    passing_relationships = {entry["id"] for entry in payload.get("createdRelationships", [])} & deleted_relationships

    for entry in payload.get("createdNodes", []):
        if entry["id"] not in passing_nodes:
            node(entry, "created")
    for entry in payload.get("createdRelationships", []):
        if entry["id"] in passing_relationships:
            continue
        relationships[entry["id"]] = {"key": entry["id"], "type": entry["type"], "from": entry["from"],
                                      "to": entry["to"], "properties": entry.get("props", {}),
                                      "change": "created", "changed_properties": {}}
    for pair in payload.get("ends", []):
        for entry in pair:
            end(entry)
    for group in payload.get("assignedNodeProperties", []):
        for change in group["changes"]:
            if change["id"] in deleted_nodes:
                continue
            item = node(change, "changed") if change["id"] not in nodes else nodes[change["id"]]
            if item["change"] == "changed":
                item["changed_properties"][group["key"]] = {"old": change.get("old"), "new": change.get("new")}
    for group in payload.get("removedNodeProperties", []):
        for change in group["changes"]:
            if change["id"] in nodes and nodes[change["id"]]["change"] == "changed":
                nodes[change["id"]]["changed_properties"][group["key"]] = {"old": change.get("old"), "new": None}
    for group in payload.get("assignedLabels", []):
        for entry in group["nodes"]:
            if entry["id"] in deleted_nodes:
                continue
            item = node(entry, "changed") if entry["id"] not in nodes else nodes[entry["id"]]
            if item["change"] == "changed":
                item["added_labels"].append(group["label"])
    for group in payload.get("removedLabels", []):
        for node_id in group["nodes"]:
            if node_id in nodes and nodes[node_id]["change"] == "changed":
                nodes[node_id]["removed_labels"].append(group["label"])
    for group in payload.get("assignedRelationshipProperties", []):
        for change in group["changes"]:
            if change["id"] in deleted_relationships:
                continue
            item = relationships.get(change["id"])
            if item is None:
                item = relationships[change["id"]] = {
                    "key": change["id"], "type": change["type"], "from": change["from"], "to": change["to"],
                    "properties": change.get("props", {}), "change": "changed", "changed_properties": {}}
                end(change["fromNode"])
                end(change["toNode"])
            if item["change"] == "changed":
                item["changed_properties"][group["key"]] = {"old": change.get("old"), "new": change.get("new")}
    for group in payload.get("removedRelationshipProperties", []):
        for change in group["changes"]:
            if change["id"] in relationships and relationships[change["id"]]["change"] == "changed":
                relationships[change["id"]]["changed_properties"][group["key"]] = {"old": change.get("old"), "new": None}
    used = {r["from"] for r in relationships.values()} | {r["to"] for r in relationships.values()}
    return {
        "nodes": list(nodes.values()),
        "relationships": list(relationships.values()),
        "ends": {key: value for key, value in ends.items() if key in used},
        "deleted": {"nodes": sorted(deleted_nodes - passing_nodes),
                    "relationships": sorted(deleted_relationships - passing_relationships)},
    }


def is_empty(changes: dict) -> bool:
    return not (changes["nodes"] or changes["relationships"]
                or changes["deleted"]["nodes"] or changes["deleted"]["relationships"])


def is_whole_repeat(changes: dict, repeats: dict[str, str]) -> bool:
    """True when everything the statement did was to create copies of what the graph holds."""
    return (bool(repeats) and not changes["deleted"]["nodes"] and not changes["deleted"]["relationships"]
            and all(item["change"] == "created" and item["key"] in repeats
                    for item in (*changes["nodes"], *changes["relationships"])))


# ---------------------------------------------------------------------- the graph as lines (snapshot)

# A snapshot is the whole graph as text: one JSON object per node, then one per relationship, each group
# ordered by element id. A value JSON has no form for is written as an object with "@type"; a property
# cannot hold a map, so such an object is never a value of the graph itself.
TEMPORAL = {"DATE": "date", "LOCAL DATETIME": "localdatetime", "ZONED DATETIME": "datetime",
            "LOCAL TIME": "localtime", "ZONED TIME": "time", "DURATION": "duration"}
# the temporal values of an element in the store's own spelling, which its constructors read back
_TYPED = ("[k IN keys({v}) WHERE valueType({v}[k]) =~ '(LIST<)?(DATE|LOCAL|ZONED|DURATION).*' | [k, valueType({v}[k]), "
          "CASE WHEN {v}[k] IS :: LIST<ANY> THEN [x IN {v}[k] | toString(x)] ELSE toString({v}[k]) END]]")
EXPORT_NODES = ("MATCH (n) RETURN elementId(n) AS id, labels(n) AS labels, properties(n) AS props, "
                + _TYPED.format(v="n") + " AS typed")
EXPORT_RELATIONSHIPS = ("MATCH (a)-[r]->(b) RETURN elementId(r) AS id, type(r) AS type, elementId(a) AS start, "
                        "elementId(b) AS end, properties(r) AS props, " + _TYPED.format(v="r") + " AS typed")
# a typed value of a snapshot, made a value of the store again: t = [name, type, is a list, written form]
_REBUILD = "CASE " + " ".join(
    f"WHEN t[1] = '{kind}' AND t[2] THEN [x IN t[3] | {make}(x)] WHEN t[1] = '{kind}' THEN {make}(t[3])"
    for kind, make in {**TEMPORAL, "POINT": "point"}.items()) + " END"
RESTORE_BATCH = 2000                           # elements per transaction of a restore


def encode_value(value: Any, written: Any = None, kind: str | None = None) -> Any:
    """A property value as a snapshot writes it. `written` and `kind` are the store's own spelling and type
    name of a temporal value."""
    if kind in TEMPORAL:                       # before the list: the driver's duration and point are tuples
        return {"@type": kind, "value": written}
    if isinstance(value, Point):
        return {"@type": "POINT", "srid": value.srid, "coordinates": list(value)}
    if isinstance(value, (list, tuple)):
        inner = kind[5:-1] if kind and kind.startswith("LIST<") else None
        return [encode_value(item, written[i] if inner in TEMPORAL else None, inner) for i, item in enumerate(value)]
    if isinstance(value, float) and not math.isfinite(value):
        return {"@type": "FLOAT", "value": "NaN" if math.isnan(value) else "Infinity" if value > 0 else "-Infinity"}
    if isinstance(value, (bytes, bytearray)):
        return {"@type": "BYTES", "value": base64.b64encode(bytes(value)).decode("ascii")}
    return value


def encode_properties(props: dict, typed: list) -> dict:
    kinds = {name: (kind.replace(" NOT NULL", ""), written) for name, kind, written in typed}
    return {name: encode_value(value, kinds[name][1], kinds[name][0]) if name in kinds else encode_value(value)
            for name, value in props.items()}


def split_properties(properties: dict) -> tuple[dict, list]:
    """The properties of a snapshot line for a restore: those the driver can send as they are, and
    [name, type, is a list, written form] for those the store has to build (dates, times, durations, points)."""
    plain, typed = {}, []

    def tagged(value: Any) -> str | None:
        return value.get("@type") if isinstance(value, dict) else None

    def built(value: dict) -> Any:
        if value["@type"] == "POINT":
            return dict(zip(("x", "y", "z"), value["coordinates"]), srid=value["srid"])
        return value["value"]

    def direct(value: Any) -> Any:
        if tagged(value) == "FLOAT":
            return float(value["value"].replace("Infinity", "inf"))
        if tagged(value) == "BYTES":
            return bytearray(base64.b64decode(value["value"]))
        return value

    for name, value in properties.items():
        first = value[0] if isinstance(value, list) and value else value
        if tagged(first) in (*TEMPORAL, "POINT"):
            is_list = isinstance(value, list)
            typed.append([name, first["@type"], is_list, [built(item) for item in value] if is_list else built(value)])
        else:
            plain[name] = [direct(item) for item in value] if isinstance(value, list) else direct(value)
    return plain, typed


def line_of(entry: dict) -> str:
    return json.dumps(entry, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def parse_lines(lines: Any) -> tuple[dict[str, dict], dict[str, dict]]:
    """Snapshot lines as (nodes by element id, relationships by element id)."""
    nodes, relationships = {}, {}
    for line in lines:
        entry = json.loads(line)
        (nodes if entry["kind"] == "node" else relationships)[entry["element_id"]] = entry
    return nodes, relationships


@dataclass
class Outcome:
    kind: str                                  # result | stored | unchanged | repeat | rejected | error | unchecked
    rows: list[dict] = field(default_factory=list)
    truncated: bool = False
    changes: dict | None = None
    rejections: list[dict] = field(default_factory=list)
    observations: list[dict] = field(default_factory=list)      # counted by the checker, not rejected
    not_checkable: list[str] = field(default_factory=list)      # rules the checker could not decide
    error_code: str | None = None
    error: str | None = None
    existing: list[str] = field(default_factory=list)           # nothing changed: ids of what was already there (RDF: the
                                                                # triples written; property graph: what the statement returned)
    repeats: dict[str, str] = field(default_factory=dict)       # repeat: what the statement would have created a second
                                                                # time -> the element id of what the graph holds
    whole: bool = False                                         # repeat: the statement did nothing else


def returned_elements(value: Any, found: dict[str, None]) -> None:
    """Collect the element ids of the nodes and relationships in a value a statement returned."""
    if isinstance(value, (Node, Relationship)):
        found.setdefault(value.element_id)
    elif isinstance(value, GraphPath):
        for part in (*value.nodes, *value.relationships):
            found.setdefault(part.element_id)
    elif isinstance(value, (list, tuple)):
        for part in value:
            returned_elements(part, found)
    elif isinstance(value, dict):
        for part in value.values():
            returned_elements(part, found)


@dataclass
class Pending:
    """One statement on its way through the store; the hook fills in the rest."""
    kind: str = "statement"                    # statement | admin | canary
    context: dict = field(default_factory=dict)
    changes: dict | None = None
    rejections: list[dict] | None = None
    observations: list[dict] = field(default_factory=list)
    not_checkable: list[str] = field(default_factory=list)
    rejected: bool = False
    repeats: dict[str, str] | None = None      # set by the hook when the statement repeats what the graph holds


class Neo4jCell:
    arm = "pg"

    def __init__(self, cell_id: str, uri: str, user: str, password: str, database: str = "neo4j",
                 max_rows: int = 200, timeout_s: float = 60.0, identifying: dict[str, list[str]] | None = None):
        self.cell_id, self.database = cell_id, database
        # node type -> the properties that identify an entity of it (identifying_properties); without it the
        # cell cannot tell a repeat from a new entity and stores what the statement creates
        self.identifying = identifying or {}
        self.max_rows, self.timeout_s = max_rows, timeout_s
        self.driver = GraphDatabase.driver(uri, auth=(user, password))
        self.pending: dict[str, Pending] = {}
        self.hook_name = f"dbtool-{cell_id}"
        self.statement_deleted: set[str] = set()   # relationships the statement being checked deletes (set by the service)
        self.not_ready = f"the commit hook of {cell_id} is not active; no unit was opened"

    def close(self) -> None:
        self.driver.close()

    # ------------------------------------------------------------------ hook

    def install_hook(self, url: str, key: str = "", wait_s: float = 30.0, refresh_s: float = 1.0) -> None:
        """Install the commit hook and wait until the store applies it and keeps applying it.

        The store reads its hooks every `apoc.trigger.refresh` (refresh_s). Right after a hook of the same
        name was removed and installed again, the store can hold the old one for a moment and then none
        for a moment. So one positive answer is not enough: the hook has to answer without a gap for
        three refresh intervals.
        """
        statement = HOOK.replace("__URL__", url).replace("__KEY__", key)
        with self.driver.session(database="system") as session:
            session.run("CALL apoc.trigger.install($db, $name, $statement, {phase: 'before'})",
                        db=self.database, name=self.hook_name, statement=statement).consume()
        deadline = time.monotonic() + wait_s
        active_since = None
        while True:
            if self.hook_is_active():
                active_since = active_since or time.monotonic()
                if time.monotonic() - active_since >= 3 * refresh_s:
                    return
            else:
                active_since = None
            if time.monotonic() > deadline:
                raise RuntimeError(f"the commit hook of {self.cell_id} did not become active within {wait_s} s")
            time.sleep(refresh_s / 4)

    def start(self, check_url: str, key: str = "") -> None:
        """What the service calls once it answers: install the hook that calls it back."""
        self.install_hook(check_url, key)

    def ready(self) -> bool:
        """Whether the store is checking writes right now; asked before every unit."""
        return self.hook_is_active()

    def remove_hook(self) -> None:
        with self.driver.session(database="system") as session:
            session.run("CALL apoc.trigger.drop($db, $name)", db=self.database, name=self.hook_name).consume()

    def hook_is_active(self) -> bool:
        """Try to write a marker node. An active hook rejects it; without a hook it is stored and removed again."""
        token = "canary:" + uuid.uuid4().hex
        self.pending[token] = Pending(kind="canary")
        try:
            with self.driver.session(database=self.database) as session:
                tx = session.begin_transaction(metadata={TOKEN_KEY: token})
                tx.run("CREATE (:DbToolCanary)").consume()
                tx.commit()
        except Neo4jError:
            return self.pending.pop(token).rejected
        self.pending.pop(token, None)
        self.admin("MATCH (n:DbToolCanary) DELETE n")
        return False

    def admin(self, statement: str, **parameters: Any) -> list[dict]:
        """A statement of the harness itself (reset, set-up). Passes the hook unchecked and is not a write attempt."""
        token = "admin:" + uuid.uuid4().hex
        self.pending[token] = Pending(kind="admin")
        try:
            with self.driver.session(database=self.database) as session:
                tx = session.begin_transaction(metadata={TOKEN_KEY: token})
                rows = [record.data() for record in tx.run(statement, **parameters)]
                tx.commit()
                return rows
        finally:
            self.pending.pop(token, None)

    # ------------------------------------------------------------------ the agent's statement

    def run(self, statement: str, context: dict, parameters: dict | None = None) -> Outcome:
        token = uuid.uuid4().hex
        pending = self.pending[token] = Pending(context=context)
        rows: list[dict] = []
        returned: dict[str, None] = {}      # element ids in the rows, in the order they came
        truncated = False
        query_type = None
        updates = False
        try:
            with self.driver.session(database=self.database) as session:
                tx = session.begin_transaction(metadata={TOKEN_KEY: token}, timeout=self.timeout_s)
                try:
                    result = tx.run(statement, parameters or {})  # type: ignore[arg-type]
                    for record in result:
                        if len(rows) >= self.max_rows:
                            truncated = True
                            break
                        rows.append(record.data())
                        returned_elements(record.values(), returned)
                    summary = result.consume()
                    query_type, updates = summary.query_type, summary.counters.contains_updates
                    tx.commit()                 # the hook runs here when the transaction changed something
                finally:
                    if not tx.closed():
                        tx.rollback()
        except Neo4jError as error:
            self.pending.pop(token, None)
            if pending.repeats:
                return Outcome("repeat", changes=pending.changes, repeats=pending.repeats,
                               whole=is_whole_repeat(pending.changes or {}, pending.repeats),
                               existing=list(dict.fromkeys(pending.repeats.values())))
            if pending.rejected:
                return Outcome("rejected", changes=pending.changes, rejections=pending.rejections or [],
                               observations=pending.observations, not_checkable=pending.not_checkable)
            return Outcome("error", error_code=error.code, error=error.message)
        except (TypeError, ValueError) as error:        # a parameter the driver cannot send
            self.pending.pop(token, None)
            return Outcome("error", error_code="DbTool.Parameters", error=f"{type(error).__name__}: {error}")
        self.pending.pop(token, None)
        if pending.changes is not None:
            if is_empty(pending.changes):
                return Outcome("unchanged", rows=rows, truncated=truncated, existing=self.still_there(returned))
            return Outcome("stored", rows=rows, truncated=truncated, changes=pending.changes,
                           rejections=pending.rejections or [], observations=pending.observations,
                           not_checkable=pending.not_checkable)
        if query_type == "r":
            return Outcome("result", rows=rows, truncated=truncated)
        # The hook was not called. Either the statement changed nothing in the end, or the hook is not
        # working and the store has just committed a write that nobody checked. The store's own counters
        # tell the two apart; when they report updates, only a working hook makes "nothing changed" true.
        if updates and not self.hook_is_active():
            return Outcome("unchecked", rows=rows, truncated=truncated)
        return Outcome("unchanged", rows=rows, truncated=truncated, existing=self.still_there(returned))

    def still_there(self, element_ids: Any) -> list[str]:
        """Of the elements a statement returned, those the graph holds. For a writing statement that changed
        nothing they are what was already there. The store tells the tool only what a statement changed, so a
        statement that returns nothing leaves nothing to name."""
        ids = list(element_ids)
        if not ids:
            return []
        with self.driver.session(database=self.database) as session:
            found = {record["id"] for record in session.run(
                "MATCH (n) WHERE elementId(n) IN $ids RETURN elementId(n) AS id "
                "UNION MATCH ()-[r]->() WHERE elementId(r) IN $ids RETURN elementId(r) AS id", ids=ids)}
        return [element_id for element_id in ids if element_id in found]

    def repeats(self, changes: dict) -> dict[str, str]:
        """Of what the statement created, the elements that repeat exactly what the graph (committed) holds:
        key of the created element -> element id of what is there (write rule CS7).

        A node is a repeat when it carries an identifying value and the graph holds a node with the same labels
        and the same properties. A relationship is a repeat when the graph holds one of the same type and with
        the same properties between the same two nodes; an end that is itself a repeat stands for the node it
        repeats. A node without an identifying value is never a repeat, and neither is anything with the same
        name and other properties (where the schema calls that name unique, the checker rejects it). A value
        the hook hands over in another form than the store keeps it (dates, times, points) never compares
        equal, so such a node is not recognised as a repeat."""
        if not self.identifying:
            return {}
        name = lambda text: "`" + text.replace("`", "``") + "`"
        found: dict[str, str] = {}
        created = {node["key"] for node in changes["nodes"] if node["change"] == "created"}
        with self.driver.session(database=self.database) as session:
            for node in changes["nodes"]:
                properties, labels = node["properties"], node["labels"]
                keys = [key for label in labels for key in self.identifying.get(label, ())
                        if properties.get(key) not in (None, "")]
                if node["change"] != "created" or not keys:
                    continue
                pattern = "".join(":" + name(label) for label in labels)
                record = session.run(
                    f"MATCH (m{pattern}) WHERE m.{name(keys[0])} = $value AND size(labels(m)) = $count "
                    "AND properties(m) = $properties RETURN elementId(m) AS id LIMIT 1",
                    value=properties[keys[0]], count=len(labels), properties=properties).single()
                if record:
                    found[node["key"]] = record["id"]
            for relationship in changes["relationships"]:
                if relationship["change"] != "created":
                    continue
                # an end the statement created is new unless it is a repeat; then it stands for what it repeats
                ends = [found.get(relationship[side], None if relationship[side] in created else relationship[side])
                        for side in ("from", "to")]
                if None in ends:
                    continue
                record = session.run(
                    f"MATCH (a)-[x:{name(relationship['type'])}]->(b) WHERE elementId(a) = $start AND elementId(b) = $end "
                    "AND properties(x) = $properties RETURN elementId(x) AS id LIMIT 1",
                    start=ends[0], end=ends[1], properties=relationship["properties"]).single()
                if record:
                    found[relationship["key"]] = record["id"]
        return found

    def size(self) -> dict:
        """Nodes and relationships in the graph (committed). Read from the store's counts, so it is cheap."""
        with self.driver.session(database=self.database) as session:
            nodes = session.run("MATCH (n) RETURN count(n) AS c").single()["c"]
            relationships = session.run("MATCH ()-[r]->() RETURN count(r) AS c").single()["c"]
        return {"nodes": nodes, "relationships": relationships}

    # ------------------------------------------------------------------ lookup for the checker

    def find(self, label: str | None, property: str, value: Any) -> list[str]:
        """Element ids of the nodes that are in the graph (committed) with this label and value."""
        name = lambda text: "`" + text.replace("`", "``") + "`"       # the names go into the text, so an index is used
        pattern = f"(n:{name(label)})" if label else "(n)"
        query = f"MATCH {pattern} WHERE n.{name(property)} = $value RETURN elementId(n) AS id"
        with self.driver.session(database=self.database) as session:
            return [record["id"] for record in session.run(query, value=value)]  # type: ignore[arg-type]

    def relation_count(self, key: str, type: str) -> int:
        """How many relationships of this type leave the node `key` in the graph before the statement, not
        counting those the statement deletes. The checker adds what the statement creates; the sum is the
        number after the statement, so replacing a relationship in one statement is not counted twice."""
        name = "`" + type.replace("`", "``") + "`"
        query = (f"MATCH (n)-[r:{name}]->() WHERE elementId(n) = $key AND NOT elementId(r) IN $gone "
                 "RETURN count(r) AS c")
        with self.driver.session(database=self.database) as session:
            return session.run(query, key=key, gone=sorted(self.statement_deleted)).single()["c"]  # type: ignore[arg-type]

    # ------------------------------------------------------------------ snapshot and restore

    snapshot_suffix = "pg.jsonl"

    def export(self) -> list[str]:
        """The whole graph (committed) as canonical lines: nodes, then relationships, each ordered by element
        id. Read in one transaction, so the two halves belong to one state."""
        nodes, relationships = [], []
        with self.driver.session(database=self.database) as session:
            with session.begin_transaction() as tx:
                for record in tx.run(EXPORT_NODES):
                    nodes.append({"kind": "node", "element_id": record["id"], "labels": sorted(record["labels"]),
                                  "properties": encode_properties(record["props"], record["typed"])})
                for record in tx.run(EXPORT_RELATIONSHIPS):
                    relationships.append({"kind": "relationship", "element_id": record["id"], "type": record["type"],
                                          "start": record["start"], "end": record["end"],
                                          "properties": encode_properties(record["props"], record["typed"])})
        by_id = lambda entry: entry["element_id"]
        return [line_of(entry) for entry in sorted(nodes, key=by_id) + sorted(relationships, key=by_id)]

    @staticmethod
    def size_of(lines: list[str]) -> dict:
        # the keys of a line are in alphabetical order, so "kind" follows the element id directly
        nodes = sum(1 for line in lines if line.partition('","kind":"')[2].startswith("node"))
        return {"nodes": nodes, "relationships": len(lines) - nodes}

    def _admin_rows(self, statement: str, rows: list, collect: bool = False) -> list[dict]:
        """A statement of the harness over a list of rows, in transactions of RESTORE_BATCH rows."""
        out: list[dict] = []
        for start in range(0, len(rows), RESTORE_BATCH):
            found = self.admin(statement, rows=rows[start:start + RESTORE_BATCH])
            if collect:
                out.extend(found)
        return out

    def restore(self, lines: list[str]) -> dict:
        """Make the graph equal to a snapshot, by the difference between the two: what the snapshot does not
        hold is deleted, what the graph lacks is created again, what differs is set back. An element that is
        in both keeps its element id. One that had been deleted is created again and gets a new id; `id_map`
        names the old and the new one. Returns the counts, the map and whether the graph then equals the
        snapshot element by element."""
        want_nodes, want_rels = parse_lines(lines)
        have_nodes, have_rels = parse_lines(self.export())
        same_rel = lambda a, b: (a["type"], a["start"], a["end"]) == (b["type"], b["start"], b["end"])

        drop_rels = [key for key, rel in have_rels.items() if key not in want_rels or not same_rel(rel, want_rels[key])]
        drop_nodes = [key for key in have_nodes if key not in want_nodes]
        make_nodes = [key for key in want_nodes if key not in have_nodes]
        make_rels = [key for key, rel in want_rels.items() if key not in have_rels or not same_rel(rel, have_rels[key])]
        set_nodes = [key for key, node in want_nodes.items() if key in have_nodes
                     and (node["labels"], node["properties"]) != (have_nodes[key]["labels"], have_nodes[key]["properties"])]
        set_rels = [key for key, rel in want_rels.items() if key in have_rels and same_rel(rel, have_rels[key])
                    and rel["properties"] != have_rels[key]["properties"]]

        def row(entry: dict, **more: Any) -> dict:
            plain, typed = split_properties(entry["properties"])
            return {"id": entry["element_id"], "plain": plain, "typed": typed, **more}

        typed_node = ("CALL (row, node) { UNWIND row.typed AS t CALL apoc.create.setProperty(node, t[0], "
                      + _REBUILD + ") YIELD node AS done RETURN count(done) AS typed }")
        typed_rel = ("CALL (row, rel) { UNWIND row.typed AS t CALL apoc.create.setRelProperty(rel, t[0], "
                     + _REBUILD + ") YIELD rel AS done RETURN count(done) AS typed }")
        id_map: dict[str, str] = {}

        self._admin_rows("UNWIND $rows AS id MATCH ()-[r]->() WHERE elementId(r) = id DELETE r", drop_rels)
        self._admin_rows("UNWIND $rows AS id MATCH (n) WHERE elementId(n) = id DETACH DELETE n", drop_nodes)
        for found in self._admin_rows(
                "UNWIND $rows AS row CALL apoc.create.node(row.labels, row.plain) YIELD node WITH row, node "
                + typed_node + " RETURN row.id AS old, elementId(node) AS new",
                [row(want_nodes[key], labels=want_nodes[key]["labels"]) for key in make_nodes], collect=True):
            id_map[found["old"]] = found["new"]
        self._admin_rows(
            "UNWIND $rows AS row MATCH (n) WHERE elementId(n) = row.id SET n = row.plain WITH row, n "
            "CALL apoc.create.setLabels(n, row.labels) YIELD node WITH row, node " + typed_node + " RETURN count(*) AS c",
            [row(want_nodes[key], labels=want_nodes[key]["labels"]) for key in set_nodes])
        end = lambda key: id_map.get(key, key)
        for found in self._admin_rows(
                "UNWIND $rows AS row MATCH (a) WHERE elementId(a) = row.start MATCH (b) WHERE elementId(b) = row.end "
                "CALL apoc.create.relationship(a, row.type, row.plain, b) YIELD rel WITH row, rel "
                + typed_rel + " RETURN row.id AS old, elementId(rel) AS new",
                [row(want_rels[key], type=want_rels[key]["type"], start=end(want_rels[key]["start"]),
                     end=end(want_rels[key]["end"])) for key in make_rels], collect=True):
            id_map[found["old"]] = found["new"]
        self._admin_rows(
            "UNWIND $rows AS row MATCH ()-[rel]->() WHERE elementId(rel) = row.id SET rel = row.plain WITH row, rel "
            + typed_rel + " RETURN count(*) AS c", [row(want_rels[key]) for key in set_rels])

        # the proof: element by element, with the new ids in the place of the old ones
        now_nodes, now_rels = parse_lines(self.export())
        verified = len(now_nodes) == len(want_nodes) and len(now_rels) == len(want_rels)
        for key, node in want_nodes.items():
            found = now_nodes.get(end(key))
            verified = verified and found is not None and (found["labels"], found["properties"]) == (node["labels"], node["properties"])
        for key, rel in want_rels.items():
            found = now_rels.get(end(key))
            verified = verified and found is not None and found["properties"] == rel["properties"] and \
                (found["type"], found["start"], found["end"]) == (rel["type"], end(rel["start"]), end(rel["end"]))
        return {"verified": bool(verified), "id_map": id_map,
                "deleted": {"nodes": len(drop_nodes), "relationships": len(drop_rels)},
                "created": {"nodes": len(make_nodes), "relationships": len(make_rels)},
                "set_back": {"nodes": len(set_nodes), "relationships": len(set_rels)}}
