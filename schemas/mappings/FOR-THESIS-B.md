# What each schema can hold: note for Thesis B (9 December 2026)

Owed since 23 November: per schema realisation, what it cannot represent. The mappings behind this note are in this folder ([`README.md`](README.md), [`S1-raw-triples.md`](S1-raw-triples.md), [`S3-flat.md`](S3-flat.md), [`S4-curated.md`](S4-curated.md)), version 0.2, checked by Thesis A's author on 9 December 2026. They go into the F4 tag before the first run that counts. The induced schema (S2) follows after the induction.

## 1. What changed in Thesis A's method

Thesis A's coverage decision (BU-08) was amended on 9 December 2026. A reference statement now has one of three levels in a realisation, fixed by the mapping before any run:

| Level | Meaning | Consequence |
|---|---|---|
| **named** | every part of the statement (subject, predicate, object, each qualifier such as city, date in force, condition, modality, priority) has a place the schema names | counts for coverage |
| **storable only** | the realisation accepts it only through a property the schema does not name, which the validator accepts and counts (rule 5 of the treatments) | outside coverage, but populated, checked and queried like the rest; reported as its own row |
| **not representable** (F1) | not even storable: it needs a type or a relation outside the patterns, or could only be written into free text | the only level that leaves the populatability and queryability denominators |

## 2. Per schema

**Not representable: nothing**, in any of the six realisations (S1, S3, S4, each in both arms). Every kind of statement can at least be stored, so no statement is excluded before population.

**Storable only** (no named place). In each realisation both arms are the same:

| | Raw triples (S1) | Flat (S3) | Curated (S4) |
|---|---|---|---|
| Kinds of statement | none | routes to a waste stream (their city), routes to a place, conditional routes, bin types, fees, duties, services, statute facts, definitions, campus places | routes to a place, bin types, fees, duties, services, statute facts, definitions, campus places |
| Qualifiers | none | city of a route, condition, "may", "must not", date in force, priority | "may", "must not", date in force, priority |

Named in both hand-made schemas: sites (address, opening hours, what they collect), AVV codes, products and their packaging. The curated schema also names routes to a waste stream with their city (through the source the rule node points to) and their conditions (the condition node); the flat schema does not.

## 3. What it means for the validator

- **Nothing changes at the write.** The treatment rules are unchanged: storable-only content arrives as properties the schema does not name and is accepted and counted, as today. In S3 and S4 that count will be large by design: it marks statements without a named place, not agent faults.
- **CS2 on the export:** an element named in a mapping resolves through the mapping; an unnamed property resolves only through the equivalence table (28 December). This is what your README already says: `not_checkable` until then.
- **No new rule and no new log field.**

## 4. What it means for comparing agent configurations

- Every statement of S1, S3 and S4 can be stored, so the denominators are the same for every configuration that runs a realisation.
- The level (named or storable only) is fixed per statement before any run, so any population figure can be split by it. If an agent configuration is better at finding a place the schema does not name, it shows in the storable-only row.

## 5. Settled on 9 December along with the mappings

- **The two RDF schema files** (S3, S4): reviewed. A script confirmed each holds exactly what the property-graph declaration holds. Names stay as in Cypher; a value on a relation is an RDF 1.2 annotation (only `HAS_COMPONENT {qty, weight_g}`); uniqueness is written as `owl:hasKey`.
- **The namespace for data** in RDF, `https://fessi.example/data/`, the same in all four schemas: confirmed.

## 6. Your deviation row D7

Of the four inputs D7 lists as not delivered, **the mappings** are delivered with this note (S2 after the induction). Still open from Thesis A: the format and unit table, the test cases of the rule list, the rule list tagged 1.0.
