# Mapping into the flat schema (S3), property graph and RDF

**Version 0.2 of 9 December 2026, checked by the author, not frozen.** The levels and reading rules M1 to M9 are in [`README.md`](README.md). The schema: [`../treatments/S3-flat/pg/schema.cql`](../treatments/S3-flat/pg/schema.cql) and [`../treatments/S3-flat/rdf/schema.ttl`](../treatments/S3-flat/rdf/schema.ttl). The flat schema is the curated one without `DisposalRule` and `Condition` (rule 2 of the treatments). Both arms reach the same level on every row.

## What changes against the curated schema

- **Elements:** the same as the curated schema ([`S4-curated.md`](S4-curated.md)) without `DisposalRule` and `Condition`. Their meanings are unchanged.
- **Routes:**
  - a route is a direct relationship: `(WasteItem)-[:ROUTES_TO]->(WasteStream)` and `(PackagingComponent)-[:ROUTES_TO]->(WasteStream)`;
  - instructions hang on items and parts: `(WasteItem or PackagingComponent)-[:HAS_INSTRUCTION]->(Instruction)`;
  - `PackagingComponent` can point to a source.
- **Elements that exist once per statement and can point to a source:** `Instruction`, `Tip`.
- **A route cannot point to a source.** It is a relationship, and the item and the stream at its ends are shared by all cities (M6). So no route has a named place for its city, and there is no named place for a condition at all.

## Kinds of statement

| Kind | Level (both arms) | Named encoding | Storable-only encoding, where not named |
|---|---|---|---|
| `route-stream` | storable only | the route itself, `(WasteItem)-[:ROUTES_TO]->(WasteStream)`, modality must by meaning (M5), but not its city | the city as an unnamed property on the relationship (property graph) or an unnamed annotation (RDF) |
| `route-place` | storable only | — | the place's name and the city as unnamed properties on a route or an instruction (M9) |
| `route-conditional` | storable only | — (no place for a condition) | condition and city as unnamed properties on the route |
| `site` | **named** | as in the curated schema: `Facility` and `(WasteStream)-[:COLLECTED_IN]->(Container)-[:LOCATED_AT]->(Facility)`, scope by address (M7.3) | operator: storable only |
| `bin` | storable only | — | as in the curated schema |
| `fee` | storable only | — | an `Instruction` hung on the item or part it concerns, amount and unit as unnamed properties; scope through its source (named) |
| `duty` | storable only | — | an `Instruction` with party, action and modality as unnamed properties; scope through its source |
| `service` | storable only | — | a `Tip` with the facts as unnamed properties; scope through its source |
| `statute` | storable only | the title alone (`Source.name`) | unnamed properties of the statute's `Source` |
| `definition` | storable only | — | an unnamed property of the statute's `Source` |
| `waste-code` | **named** | as in the curated schema; scope DE by meaning | — |
| `product` | **named** | as in the curated schema, with `(PackagingComponent)-[:ROUTES_TO]->(WasteStream)` for a part's own route | — |
| `campus-place` | storable only | — | as in the curated schema |

## Qualifiers

| Qualifier | Named where | Otherwise |
|---|---|---|
| Scope | on an instruction or tip through its source (M7.1); on a facility and what is located there through its address (M7.3); AVV codes federal and campus buildings by meaning (M7.2) | storable only, as an unnamed property; on a route as a property of the relationship or an annotation |
| Condition or exception | — | storable only, as an unnamed property |
| Modality must | on a route (M5) | — |
| Modality may, must not | — | storable only |
| Validity time | — (M8) | storable only |
| Priority | — | storable only |

## Arms

As for the curated schema. One point is particular to the flat schema:

- **The same route for two cities:**
  - In the property graph these are two parallel relationships, each with its own unnamed properties.
  - In RDF they are one triple, `item ROUTES_TO stream`, asserted once. Each city's qualifiers need their own annotation block (`{| … |}`), which RDF 1.2 gives its own reifier, so the two cities stay apart.
  
  Both are storable only. The level is the same in both arms.

## Notes

- **The difference to the curated schema in one line:** the curated schema names a route to a waste stream with its city and its condition, through the rule node and its source; the flat schema names the route but neither its city nor its condition. That is the contrast this pair was built to show (EX-03, amendment of 15 November).
- What the flat schema names: sites, waste codes, products, and routes without their city.
