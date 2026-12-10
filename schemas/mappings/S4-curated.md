# Mapping into the curated schema (S4, fessi v5.0), property graph and RDF

**Version 0.2 of 9 December 2026, checked by the author, not frozen.** The levels and reading rules M1 to M9 are in [`README.md`](README.md). The schema: [`../treatments/S4-curated/pg/schema.cql`](../treatments/S4-curated/pg/schema.cql) (byte-identical to `../v5.0/schema.cql`) and [`../treatments/S4-curated/rdf/schema.ttl`](../treatments/S4-curated/rdf/schema.ttl). Both arms reach the same level on every row.

## What each element is (M1, from the comments of fessi v5.0)

| Element | Named properties | Meaning | Exists |
|---|---|---|---|
| `WasteItem` | uid, name, synonyms | a thing that becomes waste ("Banana Peel", "Paint Can") | once for all cities (name unique) |
| `WasteStream` | uid, name | the target fraction ("Restmüll", "Hazardous Waste") | once for all cities (name unique) |
| `AVVCode` | code, name, level, is_hazardous | a code of the federal waste list | once (code unique) |
| `Material` | uid, tag, name, name_de | a material of the shared taxonomy | once (tag unique) |
| `Product` | uid, ean, name, brand, quantity, categories_tags, labels_tags, countries_tags, packaging_tags, image_url, source_api | a product identified by its EAN | once (EAN unique) |
| `PackagingComponent` | uid, shape, weight_g, food_contact, recycling_hint | a physical part of a product's packaging | once per part |
| `DisposalRule` | uid | "the wrapper for the logic" of disposal | once per rule |
| `Condition` | key | "the question node" of a rule | once per key (key unique) |
| `Instruction` | uid | an imperative ("Don't flush") | once per instruction |
| `Tip` | uid, type, text | a hint or validation note | once per tip |
| `Container` | uid | a physical bin | once per bin |
| `Building`, `Room` | uid | campus buildings, rooms in them | once each |
| `Facility` | uid, name, address, opening_hours, contact_name, contact_phone, contact_email | an outside or special location ("Wertstoffhof") | once per site |
| `Source` | uid, name, type, file_path, extraction_date, model_id | a document data was taken from | once per document |
| `Location` | name | a place name for look-ups; no pattern joins it to anything | — |
| `DictionaryEntry` | uid, name, lang, synset_id | vocabulary | once per word |

Elements that exist once per statement and can point to a source (`DERIVED_FROM`): `DisposalRule`, `Condition`, `Instruction`, `Tip`. `WasteItem`, `Product` and `DictionaryEntry` can point to a source too, but they are shared, so their source gives no scope (M6).

## Kinds of statement

| Kind | Level (both arms) | Named encoding | Storable-only encoding, where not named |
|---|---|---|---|
| `route-stream` | **named** | `(WasteItem or PackagingComponent)-[:HAS_RULE]->(DisposalRule)-[:ROUTES_TO]->(WasteStream)`, the rule `-[:DERIVED_FROM]->(Source)` for the scope (M7.1); modality must by meaning (M5). A target that is a fraction under a service's name ("Schadstoffsammlung", "Sperrmüllabfuhr") is a waste stream. | — |
| `route-place` | storable only | — (a facility is reached only through a shared stream: M2, M6) | the place's or organisation's name as an unnamed property of the rule (M9) |
| `route-conditional` | **named** | the rule `-[:HAS_CONDITION]->(Condition {key: condition text})`; `-[:IF_TRUE]->` and `-[:IF_FALSE]->` to a waste stream or a further rule. An exception is a condition whose branch `IF_FALSE` holds the route. | storable only if a branch leads to a place (as `route-place`) |
| `site` | **named** | `Facility` with name, address, opening_hours, contact_*; what it collects: `(WasteStream)-[:COLLECTED_IN]->(Container)-[:LOCATED_AT]->(Facility)`, read from the facility backwards, one `Container` per container, so a count is the number of containers. Scope by address (M7.3). | the operator (FES, AWM, BSR) as an unnamed property: that statement is storable only |
| `bin` | storable only | — (`Container` names only uid) | size, colour, rhythm as unnamed properties of a `Container`; scope through its facility (M7.3) or as an unnamed property |
| `fee` | storable only | — (no type for a fee or a service, no property for an amount) | a `DisposalRule` with amount and unit as unnamed properties, hung on the item or part it concerns where there is one; scope through its source (named); a condition through `HAS_CONDITION` (named) |
| `duty` | storable only | — (no type for a party, no named modality) | a `DisposalRule` or an `Instruction` (hung on a rule) with party, action and modality as unnamed properties; scope through its source |
| `service` | storable only | — (no type for a service) | a `DisposalRule` with the facts as unnamed properties; scope through its source |
| `statute` | storable only | the title alone is named (`Source.name`); dates, legal basis and relations to other law are not | unnamed properties of the `Source` that stands for the statute; scope: the document's own jurisdiction (M7.1) |
| `definition` | storable only | — | an unnamed property of the statute's `Source` |
| `waste-code` | **named** | `AVVCode` with code, name, level, is_hazardous; `(AVVCode)-[:HAS_PARENT]->(AVVCode)`; `(WasteItem or Material)-[:CLASSIFIED_AS]->(AVVCode)`; `(WasteStream)-[:REQUIRES_AVV]->(AVVCode)`. Scope DE by meaning (M7.2). | — |
| `product` | **named** | `Product` properties; `(Product)-[:HAS_COMPONENT {qty, weight_g}]->(PackagingComponent)-[:MADE_OF]->(Material)`; `(Material)-[:DEFAULT_STREAM]->(WasteStream)`; `(Product)-[:IS_A]->(WasteItem)`. Catalogue statements carry no scope. | — |
| `campus-place` | storable only | — (`Container`, `Room` and `Building` name only uid; an identifier holds no place name: M4) | the place as unnamed properties of a `Container` located in a `Room` of a `Building`; scope campus by meaning (M7.2) |

## Qualifiers

| Qualifier | Named where | Otherwise |
|---|---|---|
| Scope | on a rule, condition, instruction or tip through its source (M7.1); on a facility and what is located there through its address (M7.3); AVV codes federal and campus buildings by meaning (M7.2); a rule's condition whose key is only a place name (M7.4) | storable only, as an unnamed property of an element that exists once per statement; never on a shared element (M6) |
| Condition or exception | on a rule: `HAS_CONDITION` → `Condition.key` (text, M4 exception) | storable only, as an unnamed property |
| Modality must | on a route (M5) | — |
| Modality may, must not | — | storable only, as an unnamed property of the rule or instruction |
| Validity time | — (M8) | storable only, as unnamed properties (from, until) |
| Priority | — (no pattern joins two rules except a condition's branch) | storable only, as an unnamed property naming the rule or source that wins |

So a route to a waste stream, with its city and with or without a condition, is named; the same route marked "may", or dated, or with a priority, is storable only.

## Arms

The property graph and RDF carry the same content (rule 3 of the treatments). Differences in encoding only:

- **Unnamed properties** in RDF take literal values only (M3). In the property graph a property is always a literal.
- **A property on a relationship** is an RDF 1.2 annotation (`s p o {| q v |}`); only `HAS_COMPONENT` names two. An unnamed annotation property is storable only, like an unnamed property on a relationship in the property graph.
- **Names:** `fessi:DisposalRule` and so on in RDF, the same local names as the labels.
- **IRIs** hold nothing (M4). The `Source` that a rule points to resolves through its literal `fessi:name` or `fessi:file_path`.

## Notes

- **Condition keys are unique.** A condition used by two rules with different outcomes needs two keys, otherwise its branches cannot be told apart. The exporter reads a condition's branches only through the rule that has it.
- **Routes to a facility** are storable only (README, open point 3). Most A-to-Z lines name a place ("… gehört ins Recyclingzentrum (Lärchenstraße 131 …)").
- **What the curated schema names well:** routes to waste streams with their city and conditions, sites, waste codes, products. What it names nowhere: fees, duties, services, statute dates, "may", "must not", dates in force, priority. Most core statements are fees and duties (vault note "Schema mappings — what each schema can hold, 9 December 2026").
