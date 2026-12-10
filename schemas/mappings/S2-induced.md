# Mapping into the induced schema (S2), property graph and RDF

**Version 0.1 of 10 December 2026. A draft, not yet checked by the author, not frozen.** The levels and reading rules M1 to M9 are in [`README.md`](README.md). The schema: [`../treatments/S2-induced/pg/schema.cql`](../treatments/S2-induced/pg/schema.cql) and [`../treatments/S2-induced/rdf/schema.ttl`](../treatments/S2-induced/rdf/schema.ttl), made from the two replies of the induction of 10 December 2026 (`induction.reply.json` in each folder).

Unlike the other schemas, the two arms are two different schemas: the model wrote one per database type. So every table below has a column per arm, and the levels differ between the arms.

## The two schemas

**Property graph:** six node types, nine relationship patterns.

| Node type | Identified by | Named properties |
|---|---|---|
| `WasteType` | name | description, category_letter, additional_info, organisation_unit, scope, source |
| `DisposalOption` | name | kind, address, opening_hours, contact, additional_info, link, scope, source |
| `WasteCode` | code | description, level1, level2, level3, level2_3_name, level3_name, status, hazardous, scope, source |
| `ContainerType` | name | container_type, size_liters, sizes, emptying_interval, color, fee_info, notes, scope, source |
| `Fee` | label | amount, fee_type, legal_reference, conditions, waste_group, container_size_liters, container_kind, distance_range, facility_scope, valid_from, notes, scope, source |
| `Product` | barcode | product_name, product_name_de, brands, quantity, categories, categories_tags, packaging, packaging_tags, packaging_materials_tags, packaging_components, labels, image_url, source_api, found, source |

Relationships: `(WasteType)-[:DISPOSED_VIA {scope, notes}]->(DisposalOption)`, `(WasteCode)-[:CODE_DISPOSED_VIA {scope, notes}]->(DisposalOption)`, `(WasteCode)-[:CORRESPONDS_TO]->(WasteType)` (at most one), `(WasteType)-[:WASTE_TYPE_HAS_FEE]->(Fee)`, `(ContainerType)-[:CONTAINER_TYPE_HAS_FEE]->(Fee)`, `(Fee)-[:FEE_APPLIES_AT]->(DisposalOption)`, `(ContainerType)-[:CONTAINER_ACCEPTS]->(WasteType)`, `(ContainerType)-[:CONTAINER_REJECTS]->(WasteType)`, `(ContainerType)-[:VARIANT_OF]->(ContainerType)` (at most one).

**RDF:** eight classes, thirteen object properties.

| Class | Identified by | Named properties |
|---|---|---|
| `Document` | title | publisher, appliesTo, part, documentType |
| `WasteGroup` | name | description, notes |
| `WasteType` | name | notes, additionalInfo |
| `WasteCode` | code | description, hazardous, level1, level2, level3, status, disposalRouteFrankfurt, disposalRouteFRAUAS, notes |
| `DisposalOption` | name | category, address, openingHours, contact, additionalInfo, link, color, offeredSizes, emptyingInterval, feeNote, allowedItems, excludedItems, orderNote, validFrom, notes |
| `Product` | barcode | productName, productNameDe, brands, quantity, categories, categoryTag, packaging, packagingTag, packagingMaterialTag, packagingComponent, labels, imageUrl, found, sourceApi |
| `Fee` | feeId | label, feeType, amount, unit, basis, conditions, variant, containerSizeLiters, containerKind, containerSizeClass, wasteGroupName, facilityScope, distanceCondition, stepCondition, documentSection, validFrom, notes |
| `LegalProvision` | provisionId | documentTitle, section, heading, text, notes |

Object properties: every class except `Document` has one link to its `Document` (`feeDocument`, `wasteGroupDocument`, `wasteTypeDocument`, `wasteCodeDocument`, `disposalOptionDocument`, `productDocument`, `legalProvisionDocument`, each at most one); `wasteTypeDisposalOption`; `wasteCodeWasteType` (at most one); `wasteCodeDisposalOptionFrankfurt` and `wasteCodeDisposalOptionFRAUAS`; `feeWasteGroup` and `feeDisposalOption` (each at most one).

**What stands out:**

- **Both have a type for a fee,** with amount, conditions and a start date. Neither hand-made schema has one.
- **The city has a place in both, in different ways.** The property graph gives five types and the two disposal relationships a `scope` property. RDF gives every element a link to a `Document` with `appliesTo`.
- **RDF wrote the city into two names:** `wasteCodeDisposalOptionFrankfurt`, `wasteCodeDisposalOptionFRAUAS`, `disposalRouteFrankfurt`, `disposalRouteFRAUAS`. The induction saw Frankfurt and the campus only. A code's route in another city has no named place there.
- **Neither has a type for a duty or for a party.** RDF has `LegalProvision`, whose content is one text property.
- **Neither has a place for which rule wins.**

## Reading rules applied to this schema

- **Shared elements (M6).** Every type is identified by a unique name, code, label or barcode, so an element exists once for all cities. A fact that differs by city sits faithfully only on an element that exists once per statement or once per place: a `Fee`, a `LegalProvision` (RDF), a `DisposalOption` that is one place, and in the property graph the two disposal relationships, which carry their own `scope`.
- **Scope in the property graph:** the `scope` property of the element or relationship the statement sits on.
- **Scope in RDF:** through the element's own `Document` (`appliesTo`), for elements that exist once per statement or place. A relationship has no document. The two code routes take Frankfurt or the campus from the meaning of their name.
- **Free text (M4):** `notes`, `additional_info`, `description`, `fee_info`, `feeNote`, `orderNote` and `LegalProvision.text` hold no part of a statement. `Fee.conditions`, `distanceCondition` and `stepCondition` are named for conditions and hold one.
- **Modality by meaning (M5):** a disposal relationship means "must". `CONTAINER_REJECTS` (property graph) and `excludedItems` (RDF) mean "must not" for what goes into a bin or to an option.

## Kinds of statement

| Kind | Property graph | RDF |
|---|---|---|
| `route-stream` | **named**: `(WasteType)-[:DISPOSED_VIA {scope}]->(DisposalOption)`, the city on the relationship | storable only: `wasteTypeDisposalOption` is named, its city is not (both ends are shared; the city goes into an unnamed annotation) |
| `route-place` | **named**: as above, the place is a `DisposalOption` with its address | **named** where the option is one place: the city through the option's document or address |
| `route-conditional` | storable only: the route is named, a condition has no named place on it (`notes` is free text) | storable only, as for `route-stream` |
| `site` | **named**: `DisposalOption` with kind, address, opening hours, contact, scope. What it takes: the disposal relationships. The number of containers and the operator: storable only | **named**: `DisposalOption` with address, opening hours, contact; scope through its document. Operator and number of containers: storable only |
| `bin` | **named**: `ContainerType` with size, sizes, emptying interval, colour, scope | **named**: `DisposalOption` with colour, offered sizes, emptying interval; scope through its document |
| `fee` | **named**: `Fee` with amount, fee type, conditions, container size, valid_from, scope; what it is for through `WASTE_TYPE_HAS_FEE`, `CONTAINER_TYPE_HAS_FEE`, `FEE_APPLIES_AT`. The unit of the amount has no property of its own: storable only where it is not part of the value | **named**: `Fee` with amount, unit, basis, conditions, validFrom; scope through `feeDocument`; what it is for through `feeWasteGroup`, `feeDisposalOption` |
| `duty` | storable only where a named element fits the duty (a bin, an option, a waste type), as unnamed properties for party, action and modality; otherwise **not representable**: there is no element a general duty could sit on | storable only: unnamed properties of a `LegalProvision`, scope through its document |
| `service` | storable only: unnamed properties of a `DisposalOption` | **named** for the rhythm and the start (`emptyingInterval`, `validFrom` of a `DisposalOption`); the rest storable only |
| `statute` | **not representable**: no element stands for a document; `source` and `legal_reference` are text | the title is named (`Document.title`, with publisher and `appliesTo`); dates, legal basis and relations to other law are storable only, as unnamed properties of the `Document` |
| `definition` | storable only where the term is a waste type or a bin (an unnamed property); otherwise not representable | storable only: an unnamed property of a `LegalProvision` or `WasteGroup` |
| `waste-code` | **named**: `WasteCode` with code, description, levels, hazardous mark, scope; `CORRESPONDS_TO` a waste type; a code's route with its city through `CODE_DISPOSED_VIA {scope}` | **named**: `WasteCode` with code, description, levels, hazardous mark; `wasteCodeWasteType`. A code's route is named for Frankfurt and the campus only |
| `product` | **named**: `Product` with its properties; packaging parts and materials as values, not as elements of their own | **named**, likewise |
| `campus-place` | **named**: a route to a `DisposalOption` that is the place, scope on the relationship | **named** where the option is that one place |

## Qualifiers

| Qualifier | Property graph | RDF |
|---|---|---|
| Scope | named: `scope` on the two disposal relationships, on a fee, and on a waste type, option, code or bin where that element is not shared between cities | named through the document of a fee, a provision or an option that is one place; for code routes of Frankfurt and the campus by the name of the relationship. On any other route: storable only (annotation) |
| Condition or exception | named on a fee (`conditions`); on a route storable only | named on a fee (`conditions`, `distanceCondition`, `stepCondition`); on a route storable only |
| Modality must | on a route (M5) | on a route (M5) |
| Modality must not | named for what a bin rejects (`CONTAINER_REJECTS`), without its city; otherwise storable only | named for what an option excludes (`excludedItems`, the item by its name); otherwise storable only |
| Modality may | storable only | storable only |
| Validity time | the start of a fee is named (`valid_from`); an end date and every other kind: storable only | the start of a fee and of an option is named (`validFrom`); an end date and every other kind: storable only |
| Priority | storable only | storable only |

## Open points for the author

1. **`CONTAINER_ACCEPTS` and `allowedItems`.** Read here as a route ("this goes into that bin"), so "must" by meaning. They could also be read as "may". The level of "may" depends on it.
2. **A `scope` property on a shared element.** A waste type or a bin is identified by its name, so two cities' bins of the same name are one node, and the second city's write is rejected as a broken uniqueness. The mapping counts the scope as named and leaves the collision to populatability. The other reading is that such a scope is not named at all.
3. **`statute` in the property graph is the only kind without any place.** Under the rule of 9 December these statements leave populatability and queryability for the two property-graph cells of this schema.
4. **The unit of a fee's amount in the property graph.** Counted as storable only unless the amount is written as one value with its unit.
5. **The two arms differ in level for the same kind** (routes, statutes, services). That is a property of this treatment, since the model wrote two schemas, and it has to be said wherever the induced schema is compared between the database types.
