# Mapping into raw triples (S1), property graph and RDF

**Version 0.2 of 9 December 2026, checked by the author, not frozen.** The levels and reading rules M1 to M9 are in [`README.md`](README.md). The schema: rule 4 of [`../treatments/README.md`](../treatments/README.md), with [`../treatments/S1-raw-triples/pg/schema.cql`](../treatments/S1-raw-triples/pg/schema.cql) for the property graph; RDF has no schema file. Both arms reach the same level on every row.

## The named place

- **Property graph:**
  - An `Entity` carries its `name`.
  - An `Assertion` states one thing about the `Entity` it points to with `SUBJECT`. Its `predicate` is free text. The object is a literal in `value`, or another `Entity` reached with `OBJECT`.
  - The named places are these two types, their three properties and the two relationships. The free `predicate` is the place for any predicate.
- **RDF:**
  - Plain triples, any predicate, with a literal or an IRI as object; every entity has an `rdfs:label`.
  - Nothing is declared, so any triple is the generic place, including an RDF 1.2 annotation on a triple.

## Every kind is named, in both arms

A statement with qualifiers is held in the n-ary form:

- the statement is an entity of its own (property graph: an `Entity`; RDF: a resource in the data namespace);
- its parts are assertions about it:
  - one names what the statement is about (its subject);
  - one carries the predicate and its object;
  - one each for scope, validity time, condition, modality and priority, wherever present.
- A place, a party or another statute that a part names can be an entity of its own (`OBJECT` in the property graph, an IRI in RDF).

This uses only the generic place, so every kind of statement in [`README.md`](README.md) section 4, with every qualifier, is **named**. This is the expected property of the coverage decision: raw triples near 100 per cent by construction.

| Kind | Level (both arms) |
|---|---|
| all thirteen kinds | **named** |

| Qualifier | Level (both arms) |
|---|---|
| scope, validity time, condition or exception, modality (must, may, must not), priority | **named**, as assertions about the statement |

## Storable-only encodings that will occur anyway

- **Property graph:** an `Assertion` that carries a qualifier as a further property of its own (for example `Assertion {predicate: "gehört in", city: "München"}`). The generic pattern names `predicate` and `value` only, so this property is storable only. The statement it encodes is still named, because the n-ary form exists.
- **RDF:** none. Every predicate is the generic place.

## What the exporter reads

1. **A single assertion or triple** gives one statement: subject, predicate, object.
2. **A statement in the n-ary form** is an entity that is the subject of at least one assertion whose predicate resolves, through the equivalence table, to a qualifier or to the role "is about". The exporter puts its parts together:
   - the "is about" assertion gives the subject;
   - assertions whose predicates resolve to qualifiers give the qualifiers;
   - the one remaining assertion gives predicate and object.
   
   If more than one remains, each gives a statement with the same subject and qualifiers.
3. **RDF annotations:** the qualifiers of an annotated triple are the annotation's predicates that resolve to a qualifier.
4. **Property graph, unnamed properties of an `Assertion`:** read as qualifiers where their names resolve to one (storable only).

The words for the roles and the qualifiers ("gilt in", "gilt ab", "Bedingung", "muss", …) are the agent's own. They resolve through the equivalence table (common-scope rule CS2), which is why raw triples are expected to do worst on vocabulary. A name never holds a qualifier: an entity named "Sperrmüll München" gives no scope (M4).
