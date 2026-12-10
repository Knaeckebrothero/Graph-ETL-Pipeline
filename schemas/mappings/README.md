# Mappings from the reference into the schema realisations

**Status: version 0.2 of 9 December 2026, checked by the author. Not frozen.** Written by Claude. The author decided on 9 December how "can represent" is read (the two levels below), checked the drafts the same day without a change, and agreed the three open points of section 6. The mappings are frozen before the first run that counts.

One mapping per schema realisation says, before any run, where each kind of reference statement goes in that schema, and whether it goes there at all (coverage decision BU-08, reference decision BE-04). The exporter of a realisation is the inverse of its mapping: it reads the populated graph back into reference statements. This folder holds:

| File | Realisations | State |
|---|---|---|
| [`S1-raw-triples.md`](S1-raw-triples.md) | raw triples, property graph and RDF | 0.2, checked |
| [`S3-flat.md`](S3-flat.md) | flat, property graph and RDF | 0.2, checked |
| [`S4-curated.md`](S4-curated.md) | curated (fessi v5.0), property graph and RDF | 0.2, checked |
| [`S2-induced.md`](S2-induced.md) | induced, property graph and RDF | version 0.1 of 10 December 2026, a draft after the induction of that day; not yet checked by the author |

The two arms of a treatment carry the same content (rule 3 of [`../treatments/README.md`](../treatments/README.md)), so each file maps both arms in one table and names the differences in encoding. **For every row the two arms reach the same level.**

The mappings work by kind of statement and kind of qualifier, not by predicate. The predicate vocabulary and the equivalence table are frozen only with the benchmark (28 December 2026). Which reference statements cannot be represented in a realisation (the F1 log) follows mechanically: every statement gets the level of its kind, lowered by any qualifier it carries that has a lower level in that realisation.

## 1. The reference statement

As fixed by the record decision (BE-08) and the reference decision (BE-04):

- **subject, predicate, object.** The object is an entity or a value: text, a number, an amount or quantity with its unit, a date, a count.
- **qualifiers**, each present only where the source states it:
  - **scope**: the city or level (DE; a federal state; an 8-digit municipality key; the campus as an institution id). Every statement in the reference has one.
  - **validity time**: from and until, ISO 8601.
  - **condition or exception**: text.
  - **modality**: must, may, must not.
  - **priority**: which rule wins, and in which scope.
- **provenance** is not part of a mapping. It comes from the harness log for every realisation alike (common-scope rule CS6), never from provenance nodes a schema may have.

## 2. Three levels (decided by the author on 9 December 2026)

| Level | Meaning | Counts for |
|---|---|---|
| **named** | Every part of the statement (subject, predicate, object, every qualifier it carries) has a place the schema names: a type, a listed property or a relationship pattern, used for what the schema says it is (rule M1), or a place fixed by a declared meaning (rules M5 to M7). For raw triples the generic pattern is the named place. | **Coverage**, the profile axis |
| **storable only** | Not named, but the realisation accepts an encoding that keeps every part as its own value: one or more parts sit in a property the schema does not name, on an element whose meaning fits (rule M3). The validator accepts such a property and counts it (rule 5 of the treatments). | Its own row beside coverage. These statements go through population and querying like the others, with a flag |
| **none** | Not even storable: a part needs a type or a relationship the validator rejects, or it could only be written into free text (rule M4). | Failure state F1: the statement leaves the populatability and queryability denominators |

A statement takes the lowest level of its parts.

- **Coverage** is the share of core-tier statements at the level named.
- **Functional populatability** is computed over the statements that are named or storable.
- **Realised coverage** counts what ended up correctly in the graph from either level. Its loss splits into three: no place at all, no named place, or the agent failed.

## 3. Reading rules

**M1. Meaning.** An element holds only what its name and its schema's own comment say it is. For the hand-made schemas the meanings are taken from the comments of fessi v5.0 (`../v5.0/schema.cql`). Each schema file lists them.

**M2. Paths.** A statement can be named through a path of declared patterns, but only if the exporter reads it off the path without a choice. A path that can lead to several answers is no image. The typical case is a path through an element that all cities share (M6).

**M3. Storable only.** A part may sit in a property the schema does not name, on an element whose meaning fits the statement (M1). Not allowed:
- a type outside the list;
- a relationship outside the patterns;
- in RDF, an unnamed predicate with an IRI as its object. Thesis B's validator reads such a triple as a relation, and a relation outside the patterns is rejected. Unnamed predicates take literal values only.

**M4. Free text holds no part.** The text of a tip, a name, an identifier or a key never holds a qualifier, a role or a value that a statement needs. The exporter would have to read prose, and no language model may decide a match (matcher decision BE-10).
- **One exception: conditions.** The reference format itself stores a condition as text, so a text property that the schema names for conditions (curated: `Condition.key`) holds it faithfully.
- For the same reason the IRI of an entity in RDF holds nothing: the exporter never reads a city or a date out of an IRI.

**M5. Modality by meaning.**
- A routing pattern ("this goes there": `ROUTES_TO`, `DEFAULT_STREAM`, the branches `IF_TRUE` and `IF_FALSE`) means **must**, so a "must" on a route is named.
- "May" ("can also be taken to …") and "must not" ("does not belong in …") have no named place in the hand-made schemas.
- `Instruction` means an imperative ("Don't flush"). An imperative can be "must" or "must not", and the schema does not say which, so an instruction does not name a modality.

**M6. Shared elements.** Elements with a unique name or key exist once for all cities: waste items, waste streams, materials, dictionary entries, AVV codes (by code), products (by EAN), conditions (by key). A fact that differs by city cannot sit faithfully as a property on such an element: two cities' values would land on one node. Such facts need an element that exists once per statement or once per place:
- curated: rule, instruction, tip;
- both hand-made schemas: facility and container.

**M7. Scope (the city or level), in this order:**
1. **Through the source.** An element that exists once per statement and has a declared `DERIVED_FROM` link to `Source` takes the scope of the document it points to. The exporter resolves the source through its name or file path to one document of the sample:
   - by the document's title, publisher or "Gilt für" as the unit header shows them (`display_title`, `display_publisher`, `applies_to` in `experiments/sample/sample_rules.yaml`);
   - a source named only by the place a unit applies to (for example "München") also resolves;
   - two titles repeat between Frankfurt and the canary town (the canary twins), so there the title alone does not resolve and the source must also name its publisher or place;
   - the scope is that document's jurisdiction.
2. **By declared meaning.**
   - An AVV code is federal (the comment: "Legal Classification per Abfallverzeichnis-Verordnung").
   - `Building` is a campus building (the comment: "Campus buildings"), so what is located in one has the campus as its scope.
3. **By address.** A facility's named `address` names its town. What is located at the facility takes that scope.
4. **Through a condition** (the route the coverage decision named on 25 October: "DisposalRule plus Condition for jurisdiction"). A condition of a rule whose key, as a whole, is a place name of the equivalence table is read as the rule's scope.

Never through an element that all cities share (M6).

**M8. Dates in force have no named place in the hand-made schemas.**
- `Source.extraction_date` means when the data was taken, not when a rule applies.
- `Facility.opening_hours` is a fact about a facility (the object of a statement), not the validity of one.

**M9. An entity as object.** Where no pattern joins the two types, an object that is an entity can be kept by its name in an unnamed property. This is storable only; the matcher compares names and anchors, so the name carries it.

## 4. Kinds of statement

Taken from the 23 units of the sizing annotation ([vault note "Sample sizing — statement drafts"]) and the families of the reference decisions (routing, regulatory, temporal, law, hazardous, campus). Each schema file assigns a level to every kind in both arms.

| Key | Kind | Example from the drafts |
|---|---|---|
| `route-stream` | An item or material goes into a waste stream or bin | "In Frankfurt gehört Packpapier in die Altpapiertonne." |
| `route-place` | An item goes to a place, a service or an organisation | "In Frankfurt gehört ein Reiskocher ins Recyclingzentrum (Lärchenstraße 131 …)." "… Waffen zur Polizeidienststelle." |
| `route-conditional` | A route with a condition or exception | "small amounts into Y, large amounts into Z"; "auf gesonderten Antrag …" |
| `site` | Facts of a site: address, opening hours, contact, operator, what it collects and in how many containers | "Wertstoffinsel Mittlere-Isar-Str. 1: Glas braun 1, Glas grün 1, Glas weiß 2"; opening hours of the Recyclingzentrum |
| `bin` | Facts of a bin type: size, colour, emptying rhythm | the bin sizes of a fee table |
| `fee` | A fee: amount with its unit, for a service, a bin or a quantity | "Anfahrtspauschale von 50,00 Euro" |
| `duty` | What a party must, may or must not do | "… sind Abfallbehälter an ihren gewöhnlichen Standplatz zurückzustellen" |
| `service` | Facts of a collection service: what, how, how often, where, since when | "jeder Standort der mobilen Sammlung … mindestens einmal im Monat" |
| `statute` | Facts of a statute: title, dates issued, published, in force, amended; legal basis; how it relates to other law | "Satzung … vom 11. Oktober 2004"; "… bleibt § 17 Abs. 2 KrWG unberührt" |
| `definition` | What a term of a statute covers | "Hausmüllentsorgung umfasst Verwertungs- und Beseitigungsverfahren …" |
| `waste-code` | AVV code: designation, hazardous mark, parent group; an item or material classified by a code | "Abfallschlüssel 16 06 01* … Bleibatterien" |
| `product` | A product: name, brand, quantity, category; its packaging parts and their materials | the Open Beauty Facts units |
| `campus-place` | An item goes to a place on the campus | "… Packpapier in die Papierpresse hinter Gebäude 2" |

A kind's level holds for a statement of that kind with its scope. A statement that carries a further qualifier takes the lower of the kind's level and that qualifier's level (the qualifier table in each file).

## 5. What the exporter reads

The exporter of a realisation does two things:

1. It reads the encodings each file names for the level **named**.
2. It reads every other literal property of an element as a candidate statement: the element, the property's name as predicate, the value as object. It adds:
   - the scope by M7;
   - any further unnamed properties of the same element whose names resolve, through the equivalence table, to a qualifier (for example `stadt`, `gilt_ab`, `bedingung`).

   This is how statements at the level storable only are found. Whether such a candidate matches a reference statement is the matcher's decision, under the four tiers of BE-10.

The exporter never reads free text (M4), never reads a city off an IRI, and emits every occurrence, without merging.

## 6. Decided by the author on 9 December 2026

All three as Claude proposed ("I couldn't find anything I'd disagree so yes to all of them").

1. **Carriers for storable-only statements:**
   - curated: the rule node (`DisposalRule`) carries fees, duties and service facts about the disposal of something;
   - flat, which has no rule node: `Instruction` carries fees and duties, and `Tip` carries service facts;
   - both: `Source` carries statute facts and definitions.
   
   This decides little, because the level is the same whichever fitting carrier an agent uses. It only fixes that such statements are storable rather than none.
2. **The condition route for the city (M7, point 4).** It comes from the decision of 25 October. Kept.
3. **Routes to a facility:**
   - The curated and flat schemas reach a facility only through a waste stream and a container, and a waste stream is shared by all cities, so the path is no image (M2), and these routes are storable only.
   - This affects most lines of the A-to-Z lists ("… gehört ins Recyclingzentrum").
