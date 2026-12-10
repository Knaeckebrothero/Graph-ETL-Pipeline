"""What the database tool reads from a schema declaration (schemas/treatments/<realisation>/declaration.json).

Kept apart from the cells so that a script without the stores' drivers can use it (deploy/pilot/pilot.py).
"""

from __future__ import annotations


def identifying_properties(declaration: dict) -> dict[str, list[str]]:
    """For each node type of a schema declaration, the properties that identify an entity of that type: the
    type's declared identifier (an induced schema), else its unique properties; for raw triples the one
    identifying value the declaration names. A type without any is left out, and its nodes are never taken
    for repeats (the Assertion nodes of raw triples: two statements may say the same about two subjects)."""
    out: dict[str, list[str]] = {}
    value = declaration.get("identifying_value") or {}
    if value.get("node_type") and value.get("property"):
        out[value["node_type"]] = [value["property"]]
    for node_type in declaration.get("node_types") or []:
        names = [node_type["identifier"]] if node_type.get("identifier") else sorted(node_type.get("unique") or [])
        if names:
            out.setdefault(node_type["name"], names)
    return out
