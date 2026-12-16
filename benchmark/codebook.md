# Codebook for the answer key: statements and questions

**Version 0.1 of 14 December 2026, with the additions of 15 and 16 December 2026.** Accepted by the author of Thesis A for the hand coding and for the calibration with the second coder. It is revised once, after both coders have coded the calibration set, and frozen with the answer key on 28 December 2026 (annotation decision, BE-18).

Every worked example comes from a unit that is in no cell of the run (bucket `unselected` in [`experiments/sample/frozen/manifest.csv`](../experiments/sample/frozen/manifest.csv)). None of them is an item of the answer key. Unit labels such as A3 or C2 are the groups of [`experiments/sample/design/sizing_units.csv`](../experiments/sample/design/sizing_units.csv).

## 1. What this codebook is for

The answer key has two parts: **statements** (what a source unit says, one full rule or fact per statement) and **test questions** (each tied to the statements that answer it). This codebook fixes how a statement is written down and checked, and how a question is checked.

Three readers work by it, with the same text:

| Step | Who | What they do |
|---|---|---|
| Hand coding | the author | writes the statements of 24 held-out units from the unit text alone, before any draft of them exists |
| Drafting | the drafting model (Claude Sonnet 5.5, temperature 0, every call logged) | drafts the statements of every other unit; sections 2 to 4 are its instructions |
| Verification | the author | checks every draft against its unit: accept, edit or reject; sets the flags |
| Blind second pass | the second coder (Rachid Yagubi) | checks every statement and every question without seeing the author's codes or any output of a run |
| Adjudication | the author | decides every disagreement; both codings and the reason go into the log |

The codebook is revised once, after the calibration set has been coded by both, and is frozen with the answer key on 28 December 2026 (annotation decision, BE-18).

## 2. What one statement is

### 2.1 Grain

**G1. One statement is one predicate with everything that qualifies it:** one duty, right, prohibition or fact, with whom it binds, where it applies, from when, under which condition or exception, and which rule wins. It is never cut into fragments (size decision, BE-11). A graph that holds a rule without one of these parts holds it wrongly, with no part credit, so every part has to be written down. A qualifier belongs to its statement even when the unit puts it in a sentence of its own („diese Pflicht gilt auch für …“, „Ausnahmen … können nur in besonderen Einzelfällen zugelassen werden“).

> „(2) Die Pflichtigen haben ferner Änderungen im Bestand der Müllbehälter und Änderungen des Leerungsrhythmus der in Abs. 1 genannten Stelle unverzüglich schriftlich anzuzeigen. Gleiches muss erfolgen, wenn der Gebührenbescheid mit der in Anspruch genommenen Leistung nicht übereinstimmt.“ (Munich 271 § 9, `ubfc92ccd2094`)

One statement: the second sentence only adds a further case to the duty to report and stays inside it.

**G2. A second predicate is a second statement:**
- a second duty, right or prohibition in the same sentence;
- a legal consequence with a verb of its own („Bei Verstößen gegen dieses Verbot kann die Stadt durch Einzelanordnung nach § 11 die erforderlichen Maßnahmen treffen“, Munich 271 § 4 (1));
- a second modality: one statement never carries a must and a may.

> „Auf Verlangen der Stadt haben sich die Anlieferer an allen Annahmestellen auszuweisen und alle Auskünfte zu erteilen, die für eine geordnete Entsorgung der Stoffe erforderlich sind (z. B. Auskunft über Herkunft, Menge, Zusammensetzung der angelieferten Stoffe).“ (Munich 277 § 9, `u422f2439a6b0`)

Two statements: the duty to show identification, and the duty to give information. Both carry the condition „auf Verlangen der Stadt“.

**Typical slip:** one statement per sentence. The cut follows the predicates, not the full stops: the one sentence here gives two statements, the two sentences under G1 give one.

**G3. What stands under one predicate stays one statement:**
- a list of items under one duty: „… haben am Anfallort den Abfall mindestens zu trennen in: 1. Verkaufsverpackungen … 2. Papierabfall 3. Bioabfall 4. Restmüll 5. Textilabfall 6. Sperrmüll.“ (Munich 271 § 5a (1), `u3c290690cb1f`);
- two objects joined by „und“ under one verb: „die Menge der … anfallenden Abfälle und ihren Schadstoffgehalt so gering wie … möglich … zu halten“;
- two conditions of one rule, and two criteria under one „so … dass“.

**G4. Values that each answer a question of their own are separate statements; values that answer one question together are one.** Separate: each amount of a fee table, each date of a statute (issued, decided, published, each amendment), each list entry with its own target. Together: the routes of one item, the opening hours of one place, the three glass colours of one site, the legal bases of one statute. In Munich 271 § 5a (2) the pilot areas Allach and Schwabing-Mitte share one target (the yellow bin) and are one statement; Lehel has another target (yellow sacks) and is a second one.

**G5. Examples and naming brackets stay inside their statement.** „z. B. Auskunft über Herkunft, Menge, Zusammensetzung“ belongs to the duty it illustrates. „(nachfolgend „Wertstoffe“, z. B. Papierabfall Bioabfall)“ stays in the sentence it stands in.

**G6. These give no statement:**
- aims and reasons (what a measure is meant to achieve), captions and side panels that repeat the text;
- a sentence that only points elsewhere („Einzelheiten hierzu werden in … geregelt“); it is folded into the statement before it;
- a line whose content was removed by redaction;
- in a catalogue entry: the product's name, brand and quantity (they identify the product in its packaging statement).

An aim: „Zweck des Gesetzes ist es, die Kreislaufwirtschaft zur Schonung der natürlichen Ressourcen zu fördern …“ (KrWG § 1, `ub69dc6b83388`). A pointer: „Einzelheiten werden in der Geschäftsordnung nach § 35 Absatz 4 Satz 1 geregelt.“ (BattDG § 36, `u0dbdc527e41c`). Neither gives a statement.

### 2.2 Wording

**G7. Only what the unit says.** No outside knowledge and no inference beyond the text.
- An abbreviation or number the unit does not explain stays as it is: the Munich site list says „lvp 2“, so the statement says „eingetragen: lvp 2“, not "two containers for light packaging". A row of the student list says „elektrische Zahnbürste WHS, sonst RM“ (`u5efe5e4f10d2`); „WHS“ and „RM“ stay as they are.
- No count or summary the unit does not give, no translation, no added level names („Gruppe“, „Kapitel“).
- A condition the sentence does not name is not read into it from the sentence before.

**G8. In the unit's own words, in German.** The unit's verbs and terms of art are kept („überlassen“, not „abgeben“), and so is every hedge („möglichst“, „geeignet“, „ausreichend“, „in ihrer jeweils gültigen Fassung“). Spelling, signs and typing errors of the unit are kept („Benützung“ stays „Benützung“). A request keeps its form („Bitte …“) and is not turned into a fact.

**G9. Every statement stands alone.**
- It opens with where it applies: „In Frankfurt …“, „In München …“, „In Berlin …“, „Auf dem Campus der Frankfurt UAS …“, „In Deutschland …“. A catalogue statement names the product with brand, quantity and barcode instead.
- No pronoun and no pointing back („sie“, „in diesem Fall“, „diese Pflicht“): the duty, the service or the condition is named again.
- What the passage is about (the bin, the fee, the service) is named again in every statement, even where the unit's sentence leaves it to the sentence before. Naming it is ordinary reading: the statement stays explicit (4.11) and is not multi-hop (4.10). A condition is different: it is carried only where the unit's own sentence states it (G7).
- It names its statute where rules could be confused („nach der Hausmüllentsorgungsgebührensatzung“), and a „§“ names the statute it belongs to.

> „In den Fällen des § 3 Abs. 13 entsteht die Gebührenschuld mit Beginn des auf den Aufstellungstag folgenden Kalendermonats. Sie endet in diesen Fällen mit Ablauf des Monats, in dem die Abfuhr wieder eingestellt wird.“ (Munich 272 § 4, `ue8a66eee80d3`)

The second statement says what „Sie“ and „in diesen Fällen“ stand for: „In München endet nach der Hausmüllentsorgungsgebührensatzung die Gebührenschuld in den Fällen des § 3 Abs. 13 mit Ablauf des Monats, in dem die Abfuhr wieder eingestellt wird.“ It is explicit. It is multi-hop only because § 3 Abs. 13 stands in another unit, not because of „Sie“.

**Typical slip:** the unit's sentence copied as it stands („Sie endet in diesen Fällen …“), without the place, the statute and the thing it is about. In the pool of all statements such a sentence could belong to any city.

**G10. An ambiguous passage is not resolved.** The statement keeps the unit's wording, gets the flag *ambiguous*, and a note names the two readings. No second statement is written for the other reading (evidence decision, BE-06). A row that contradicts itself is written with both values as they stand, with a note.

> Line 9 of unit E5 (Munich 271 § 1a (2)): „… dürfen … Speisen und Getränke nur in pfandpflichtigen, wiederverwendbaren Verpackungen … ausgegeben werden; diese Pflicht gilt auch für Verkaufsflächen, die im Eigentum der Stadt stehen, sowie auf allen in der Baulast der Stadt stehenden Straßen, Wege und Plätze …“

Whether sales areas and streets are bound only at events or always, the text leaves open: one statement, flagged ambiguous.

### 2.3 References to other rules

**G11.**
- A reference that says which thing the rule is about stays inside the statement: „Die Benutzung der Wertstoffbehälter (§ 5 Abs. 2 Satz 4 der Hausmüllentsorgungssatzung) ist gebührenfrei“. Tag *multi-hop* if the place referred to is outside the unit; a reference inside the same unit is not multi-hop.
- A sentence on how two sets of rules relate is a statement of its own and names both sides (kind `statute`, family law): „In München gilt für die Städtische Hausmüllentsorgung die Allgemeine Abfallsatzung in ihrer jeweils gültigen Fassung, soweit sich aus den nachfolgenden Bestimmungen der Hausmüllentsorgungssatzung nichts anderes ergibt.“ „In München bleibt nach der Hausmüllentsorgungssatzung § 17 Abs. 2 Kreislaufwirtschaftsgesetz (KrWG) unberührt.“ (lines 3 and 4 of unit E5). The same holds for „… gelten entsprechend“.
- Technical rules and standards are not law: a statement that cites them is an ordinary rule with the tag *multi-hop*.

### 2.4 Tables and catalogue entries

**G12. One statement per data row, by the pattern of its source:**

| Source | Pattern |
|---|---|
| A-to-Z lists (FES, Recyclingzentrum, the student lists) | One statement per item row: the item and its route, with the address the row gives. Several routes in one cell are one statement; they keep the unit's order and its „;“, never „oder“. A row has no verb, so its predicate is always „gehört zu“, whatever the sentence needs for its grammar („gehören zum“, „in die“); only a row whose own words hold a verb keeps that verb. A row with two route columns (Frankfurt and campus) gives one statement per filled column, because one statement never spans two scopes |
| Site lists (Munich recycling islands) | One statement per site and fraction present; glass is one statement with its three colour counts. An empty cell gives nothing, and no statement says „keine“ |
| Fee tables | One statement per row: what the fee is for and its amount with the unit |
| Waste-code lists | One statement per row, heading rows included: the code with its designation. A six-digit code carries its group as the unit gives it: „In Deutschland hat im Abfallverzeichnis der AVV der Abfallschlüssel 03 02 01* die Abfallbezeichnung „halogenfreie organische Holzschutzmittel“ (unter 03 02: „Abfälle aus der Holzkonservierung“).“ (line 1 of unit C3) If the group heading stands in another unit, the statement is multi-hop |
| The preamble of a statute | One dated statement each for the statute's date, the council's decision, the publication and every amendment, with its gazette reference. Several legal bases under one „aufgrund von … und …“ are one statement |
| Catalogue entries | One statement on the packaging, only where the packaging word names a material. A list inside one field is one statement |

Examples from units outside the sample: „In Frankfurt gehören Waffen zur Polizeidienststelle.“ · „Waschbecken → Wertstoffhof Nord; Wertstoffhof West; FES-Abfallumladeanlage“ (one statement, three routes) · „In München sind für die Wertstoffinsel Mittlere-Isar-Str. 1 eingetragen: Glas braun 1, Glas grün 1, Glas weiß 2.“

Rows of the student list (`group3-abfall-abc-csv`, the city's column), also outside the sample:
- „Joghurtbecher → Verpackungstonne“ gives „In Frankfurt gehören Joghurtbecher in die Verpackungstonne.“
- „Altglas → Kofferraumservice;Altglascontainer“ is one statement with two routes: „In Frankfurt gehört Altglas zu: Kofferraumservice; Altglascontainer.“
- „Pfannen → Betriebshöfe FES;Haushaltsübliche Mengen = Restabfall;Größere Mengen = Wertstoffhöfe;Kofferraumservice“ is one statement; the cell is kept as it stands, with its conditions (kind `route-conditional`).
- „Munition → Melden Sie diese der Polizei oder Kampfmittelräumdienst“ keeps its form as an instruction (modality must, 4.4).
- „Computer → ?“ gives none.

No statement comes from: rows that carry only a letter, empty rows, placeholder rows („Wächeständer → ?“), codes of the invented chapters 21 and 22 of the campus workbook, and columns that only repeat the item's name. Two rows that are one item misspelt („Warmfläsche“, „Wärmflasche“) give one statement.

**G13. Left out everywhere:** phone and fax numbers, e-mail addresses, web addresses and image links, map coordinates, record numbers, and technical fields of a catalogue entry (`found`, `source_api`, tag lists that repeat a plain field). The opening hours of a place are one statement per unit, with the place's address, however many rows repeat them. A rule a table repeats on every row counts once per unit.

**G14. Repeats.** A fact that also stands in another unit is written where it stands. If its content is the same (same item, same set of routes; the same hours), it points to its first occurrence (field `same_as`) and is counted once. A copy that differs in content is a statement of its own. The Munich site list holds the address Ingeborg-Bachmann-Straße 28 in two units with the same entries (lvp 2; Glas braun 1, Glas grün 1, Glas weiß 1; `u5d940a9b1985` and `u1884c375221d`): the statements of the unit that comes later in the run order point to those of the earlier one and are counted once.

**G15. A statement outside the population is still written,** as a sentence with the family *outside* and no further slots (section 3). This keeps "missed" apart from "judged outside" when two keys are compared. In the coding sheet an empty cell means inside; only „outside“ is picked.

## 3. Inside or outside the population

The answer key stands for **"waste rules for a Frankfurt household or the Frankfurt UAS campus, with the law behind them"** (population decision, BE-01). Rules of Munich and Berlin count where a household there is bound by them.

A statement is **inside** when it is one of these:
1. a rule for a household or the campus: what to do with waste, where it goes, what it costs, what is forbidden;
2. a duty someone owes to households or the campus: the city collects, advises, informs; a producer takes back or informs end users;
3. a definition those rules use;
4. the law behind such a rule: the legal basis a statute names, or how two sets of rules relate.

It is **outside** when it is about how authorities, producers or firms work among themselves, about how the city organises itself, about waste of other origins than households and the campus, or about waste neither of them has.

Rulings that settle the usual doubts (sizing review of 7 December and federal screen of 8 December 2026):
- Duties on every holder of waste count where in practice the campus is bound (keeping a register of hazardous lab waste, proving its disposal).
- Voluntary take-back counts where it gives a household or the campus a return route.
- Information that producers or their bodies owe to end users counts.
- Rules on what shops sell, offer or charge do not count.
- A sentence on how a fee is charged (advance payments, the notice, due dates) is inside when it says what the fee debtor pays, when, or by which notice they are charged (a yearly one, a separate one). It is outside when it only says which office acts; an office named beside the notice does not make it outside.
- A norm that is only mentioned („bleibt unberührt“) is not thereby the legal basis of the rule; the sentence itself is still a statement (G11).
- A start date that has passed does not make a sentence count if the rule is stated elsewhere.
- A waste-code row is inside when a household or the campus has such waste; for a household that means the Frankfurt lists hold a route for the item. A heading row is inside when it holds an inside code.
- A row of an A-to-Z list is inside as it stands: these lists are the measure of what a household has. How likely a household is to have the item is not judged.
- A catalogue packaging statement is inside only if a bin can follow from the word: „carton“ yes; „ricarica“, „boite“, „en:green-dot“ no.

Examples, from unit E5 (Munich 271 § 1 and § 1a) and the catalogue unit D2; the rows from the fourth on come from other units outside the sample (two catalogue entries, Munich 276 § 4 and 272 § 3 (7), ElektroG § 38, VerpackDG § 12, the student list):

| Sentence | Inside? | Why |
|---|---|---|
| „In München hat jede/-r Benutzer*in der Städtischen Hausmüllentsorgung die Menge der bei ihr oder ihm anfallenden Abfälle und ihren Schadstoffgehalt so gering wie nach den Umständen möglich und zumutbar zu halten.“ | inside | a duty of the household |
| „In München berät die Landeshauptstadt München die Bürger*innen über die Möglichkeiten zur Vermeidung und Verwertung von Abfällen.“ | inside | a duty owed to households |
| „In München bestellt die Landeshauptstadt München zur Beratung über die Vermeidung und Verwertung von Abfällen Abfallberater*innen.“ | outside | how the city organises itself |
| „Die Verpackung von „La Roche-Posay Lipikar Surgras Pain Physiologique anti-déssèchement“ (La Roche-Posay, 150 g, Barcode 3433422404533) ist „carton“.“ | inside | the packaging word names a material, which decides the bin |
| „… gehört zu den Kategorien „Hygiène, Savons, Savons dermatologiques“.“ | outside | says nothing about disposal |
| „Die Verpackung von „Glossy blond Spülung, naturblondes und blondiertes Haar“ (Balea, Balea professional, 200 ml, Barcode 4010355426116) ist „Kunststoff,Tube“.“ | inside | the packaging word names a material |
| „Die Verpackung von „baume à lèvre nourrissant“ (adopt, 1, Barcode 3701429830991) ist „15ml“.“ | outside | names no material |
| „In München werden nach der Gartenabfallgebührensatzung die Gebühren innerhalb eines Monats nach Erhalt des Gebührenbescheides zur Zahlung fällig.“ | inside | how a fee is charged: says when the fee debtor pays |
| „In München entscheidet nach der Hausmüllentsorgungsgebührensatzung bei laufender Benützung des Städtischen Entsorgungsdienstes die Stadt, welche Gebühren gemäß Abs. 2 bis 6 erhoben werden.“ | outside | how a fee is charged: says only who decides |
| „In Deutschland teilt nach dem ElektroG die zuständige Behörde der Gemeinsamen Stelle die von ihr registrierten Hersteller und Bevollmächtigten mit.“ | outside | authorities among themselves |
| „In Deutschland ist nach dem VerpackDG Endvertreibern die Bereitstellung im Bundesgebiet von leichten Kunststofftragetaschen, die dazu bestimmt sind, in der Verkaufsstelle mit Waren befüllt zu werden, verboten.“ | outside | what shops hand out |
| „In Frankfurt gehört Altöl zu: Fachhandel / Hersteller.“ | inside | a row of an A-to-Z list |

All 20 rows of unit C3 (waste codes of the wood, paper, leather and textile industries) are outside, and so is everything in units E8 and E9 (the battery act on how the authority and the producers' body work).

## 4. The slots of a statement

What the coder fills in for every inside statement. Each slot has its definition, its values and two examples.

| Slot | Filled by | Values |
|---|---|---|
| Sentence | coder | German, the unit's words |
| Subject, predicate, object | coder | cut out of the sentence |
| Scope | coder | one code |
| Modality | coder | must, may, must not, or empty |
| Condition or exception | coder | text, or empty |
| Validity | coder | from, until, as the unit states them, or empty |
| Priority | coder | which rule it wins over or yields to, and where that is written, or empty |
| Kind | coder | one of 13, or `other`; a second kind where 4.8 asks for one |
| Tags *multi-hop*, *hazardous*, *jurisdiction* | coder | tick |
| Flags *explicit or interpreted*, *unambiguous or ambiguous* | coder | one of each |
| Anchor | coder | the exact words of the unit the statement rests on |
| Family, the other tags, tier, record id | a program, by the rules below | — |
| Flag *corroborated or single-source* | the authority pass (4.11) | — |

### 4.1 Sentence

The whole statement as one German sentence by rules G1 to G11. It is the master: every other slot repeats a part of it and adds nothing to it.

- „In München haben sich nach der Hausratsperrmüll-, Wertstoff- und Problemmüllsatzung die Anlieferer auf Verlangen der Stadt an allen Annahmestellen auszuweisen.“
- „In München beträgt nach der Hausmüllentsorgungsgebührensatzung die Gebühr je 770 l- und 1.100 l-Behälter pro Zugvorrichtung 277,00 Euro.“

### 4.2 Subject, predicate, object

**Subject:** what the statement is about. **Predicate:** what is said of it, in the unit's verb. **Object:** the thing or value it is said with: a name, a set of names, a text, a number, an amount with its unit, a date or a count. All three in the unit's words; no word from any schema (reference decision, BE-04).

To find them, first see which of two shapes the statement has.

- **A thing has a value** (a fee, a route, a site, a bin, a service, a definition, a code, a product). Ask what the value is the value of. That thing is the subject; the value is the object (an amount, a place, a time, a rhythm, a name, a text); the verb that joins them is the predicate, with the noun it needs („Gebühr beträgt“). The subject is then often not the grammatical subject of the sentence: in „Die Gebühr je 770 l- und 1.100 l-Behälter beträgt pro Zugvorrichtung 277,00 Euro“ the grammatical subject is „die Gebühr“, but the amount is the price of a tow bar, so the tow bar is the subject. The test for a fee word: where the sentence can be said with „kostet“ („eine Zugvorrichtung kostet 277,00 Euro“), the fee word is the link between a thing and its price and belongs to the predicate. Where the sentence says something else of a fee or a fee debt (when it arises, when it is due), the fee or the debt is itself the thing: Gebührenschuld · entsteht · mit Erwerb der Kunststoff-Müllsäcke, with the condition „im Fall des § 3 Abs. 8“ (Munich 272 § 4, `ue8a66eee80d3`). What such a fee is for is not added from outside the sentence.
- **Someone must, may or must not do something.** Who it is, is the subject (if the unit names no one: what the duty is about). The action with its modal word and its negation is the predicate („haben zu erteilen“, „dürfen nicht“). What the action is done to is the object.

A condition or another qualifier goes into its own slot, not into the predicate. A part of the answer that only says within what time (a deadline: „innerhalb eines Monats nach Erhalt des Gebührenbescheides“) stays in the object (4.5). Read in a row, the three cells make a short sentence, and the predicate always holds a verb.

| Kind (4.8) | Subject | Predicate | Object |
|---|---|---|---|
| a route | the item or material | in running text the unit's verb („ist … zuzuführen“); for a row of an A-to-Z list always „gehört zu“ | the bin, stream or place; a set where the row lists several |
| a site | the site, by name or address | what is stated of it („eingetragen“, „Öffnungszeiten“) | the value |
| a bin or a service | the bin type or the service | what is stated of it („wird geleert“, „gibt es in den Größen“) | the value |
| a fee | what the fee is for | „Gebühr beträgt“, „ist gebührenfrei“ | the amount with its unit |
| a duty | the party, if the unit names one; otherwise what the duty is about. No party is added | the action | what the action applies to |
| a statute | the statute by its title | „in Kraft seit“, „geändert am“, „gilt neben“, „bleibt unberührt“ | the date or the other norm |
| a definition | the term | „umfasst“, „ist“ | the definition |
| a waste code | the code, six digits, the star kept | „hat die Abfallbezeichnung“ | the designation |
| a product | the product with brand, quantity and barcode | „Verpackung ist“ | the packaging word |

- Anlieferer · haben sich auszuweisen · an allen Annahmestellen
- Zugvorrichtung je 770 l- und 1.100 l-Behälter · Gebühr beträgt · 277,00 Euro pro Zugvorrichtung

Numbers and dates are written as the unit writes them (decimal comma, „1.100“). A program normalises them later.

One real line per pattern, from units outside the sample:

| Kind | Subject | Predicate | Object |
|---|---|---|---|
| a route (`uec1ccab52905`) | Altglas | gehört zu | Kofferraumservice; Altglascontainer |
| a site (5.4) | Wertstoffinsel Grimmeisenstraße 20 | eingetragen | Altkleider 1 |
| a fee (5.2) | Zugvorrichtung je 770 l- und 1.100 l-Behälter | Gebühr beträgt | 277,00 Euro pro Zugvorrichtung |
| a duty (`u71c100881f63`) | die benutzungspflichtigen Hausmüllbesitzer*innen im Sinne des § 3 Abs. 2 | haben zu überlassen | den Hausmüll der Städtischen Hausmüllentsorgung |
| a statute (`u543fd55cd28e`) | Hausmüllentsorgungssatzung | bleiben unberührt | andere Straf- und Bußgeldvorschriften, insbesondere § 326 Abs. 1 StGB und § 69 KrWG |
| a definition (`ue94f3e7f47d5`) | Problemabfälle | sind | getrennt erfasste, schadstoffhaltige Abfälle aus Haushalten und haushaltsüblichen Kleinmengen … |
| a waste code (unit C3) | 03 02 01\* | hat die Abfallbezeichnung | halogenfreie organische Holzschutzmittel |
| a product (`u1aaed1df934f`) | „Glossy blond Spülung, naturblondes und blondiertes Haar“ (Balea, Balea professional, 200 ml, Barcode 4010355426116) | Verpackung ist | Kunststoff,Tube |

**Typical slips,** all on the fee line:
- the grammatical subject as the subject: „Die Gebühr“ instead of what the fee is for. Every fee line of a statute would then have the same subject;
- qualifiers in the predicate: „beträgt pro Zugvorrichtung je 770 l- und 1.100 l-Behälter“ instead of „Gebühr beträgt“;
- a predicate without its verb: a condition („auf Antrag“) in the predicate cell. The predicate always holds the verb; the condition has its own slot (4.5).

### 4.3 Scope

Where the statement applies. One code:

| Code | Meaning |
|---|---|
| `DE` | federal law |
| `DE-HE`, `DE-BY`, `DE-BE` | a federal state |
| `06412000` | Frankfurt am Main |
| `09162000` | München |
| `11000000` | Berlin |
| `06412000/FRA-UAS` | the Frankfurt UAS campus, inside Frankfurt |
| `none` | catalogue statements only: the unit names no place, and a product's packaging holds everywhere. A graph that adds a place to such a statement does not match it |

The scope follows the source that gives the rule: the line „Gilt für:“ at the head of the unit, unless the sentence or the column names another place. A place smaller than a city (a district, a pilot area, a street) is not a scope; it goes into the condition (record decision, BE-08).

- Munich 277 § 9, head „Gilt für: München“: `09162000`.
- A row of the campus A-to-Z list (head „Gilt für: Frankfurt University of Applied Sciences, Frankfurt am Main“) with a route in the column „Entsorgungsweg FES“: `06412000`, because it is the city's route. A route in the campus column: `06412000/FRA-UAS`.

A narrow scope never makes a statement weaker; it only says where it holds (BE-06).

In the coding sheet the scope is written on the first line of a unit. An empty cell below it means the same scope as the line above.

### 4.4 Modality

Whether the statement binds, permits or forbids. Set only where the unit's words carry it, and in the unit's own form: a duty is not rewritten as a fact, nor a request as a duty.

| Value | The unit says | Example |
|---|---|---|
| must | „hat … zu“, „ist/sind … zu“, „muss“, „ist verpflichtet“; also „darf nur“ (the restriction is the duty) | „… haben … alle Auskünfte zu erteilen“ |
| may | „kann“, „darf“ (without „nur“ or „nicht“), „das Recht, …“ | „Die Beauftragten der Stadt können … verlangen, dass ihnen ungehinderter Zutritt zum Grundstück gewährt wird.“ (Munich 271 § 10) |
| must not | „darf nicht“, „ist verboten“, „ist untersagt“, „ist nicht zulässig“, „gehört nicht in“ | „… ist die Einrichtung eigener Erfassungssysteme für Verkaufsverpackungen aus privaten Haushalten auf anschlusspflichtigen Grundstücken untersagt.“ (Munich 271 § 5a (2)) |
| empty | plain facts and amounts: „beträgt“, „umfasst“, „ist gebührenfrei“, a row of a list | „Die Gebühr … beträgt … 277,00 Euro.“ |

„Soll“ and „Bitte …“ take the closest value, must, and the word stays in the sentence; such statements are counted (BE-08). The modality is that of the statement's own verb, whoever is bound: a power of the city („Die Stadt kann … Anordnungen treffen“) is a may.

A row of a list carries no modality unless its words do: „Waffen → Polizeidienststelle“ says where something goes, not that anyone must. Empty and must are two different values, in the key and in every comparison with a graph: a route without „must“ does not match a statement that says must, nor the other way round. What the route pattern of a schema stands for is said in that schema's mapping, not here.

- A row whose words do carry it: „Munition → Melden Sie diese der Polizei oder Kampfmittelräumdienst“ (student list, `ubd44f6116c3c`) is a must, and the instruction stays in the sentence.
- „Dürfen nur“: „Unbehandelte pflanzliche Küchenabfälle … sowie Gartenabfälle … dürfen, sofern sie wegen nachweislicher Eigenkompostierung auf dem eigenen anschlusspflichtigen Grundstück nicht der Städtischen Hausmüllentsorgung übergeben werden, nur durch Verrotten im Garten der Abfallbesitzer*innen verwertet werden“ (Munich 271 § 4 (2), `u71c100881f63`) is a must; the „sofern“ clause is its condition (4.5).

**Typical slip:** must on a fee line, because a fee has to be paid. „Die Gebühr … beträgt … 277,00 Euro“ has no word of duty and stays empty. That a fee binds is carried by the kind `fee`, which gets the tag *rule* (4.10).

### 4.5 Condition or exception

The words of the unit that limit when or for whom the statement holds, copied: „auf Verlangen der Stadt“, „auf Antrag der bzw. des Gebührenschuldner*in“, „in den Pilotgebieten Allach und Schwabing-Mitte“. An exception is written the same way. The slot is filled only where the words decide something: whether the rule applies, or which of two rules does.

- „Die Benutzung der Wertstoffbehälter … ist gebührenfrei; dies gilt nicht für die Fälle des § 3 Abs. 5 Sätze 3 ff.“ (Munich 272 § 1): exception „gilt nicht für die Fälle des § 3 Abs. 5 Sätze 3 ff. der Hausmüllentsorgungsgebührensatzung“, and the tag *multi-hop*, because those cases stand in another unit.
- A deadline inside a duty is not a condition and not a validity: „spätestens einen Monat vor der bezugsfertigen Herstellung … schriftlich anzuzeigen“ (Munich 271 § 9) is part of what must be done and stays in the object.

### 4.6 Validity

From when and until when the rule holds, exactly as the unit states it, at the unit's precision. Only where the unit gives a date for the rule.

- Munich 271 § 5a (2), the pilot areas: „im Rahmen des Pilotversuchs … (2024 bis 2026)“: from `2024`, until `2026`. Where a unit dates a scheme, every statement about that scheme carries the date.
- A statute's own dates (issued, decided, published, amended) are not the validity of some other statement. Each is a statement of the kind `statute` whose object is the date (G12).

Further rules:
- Where the date of a rule stands in another unit, the statement carries none.
- The version date of a law that a statement cites („in der Fassung vom …“) is part of the citation, not a validity.
- A date that looks wrong is kept as the unit gives it, with a note.
- A program turns the stated dates into intervals at the freeze. The coder never computes a date.

### 4.7 Priority

Which rule wins where two rules meet. Filled only where a unit of the sample says so; the coder never works out precedence from the rank of the sources or from legal reasoning (conflict decision, BE-12). The entry names the rule this statement wins over or yields to, and the unit in which that is written.

- Munich 271 § 5a (2): „Abweichungen von Satz 1 ergeben sich im Rahmen des Pilotversuchs … aus den nachfolgenden Sätzen“. Each pilot-area statement wins over the general rule of Satz 1 (packaging goes to the public recycling islands); written in the same unit.
- „Andere Straf- und Bußgeldvorschriften, insbesondere § 326 Abs. 1 StGB und § 69 KrWG bleiben unberührt“ (Munich 270 § 9 (2)): a statement of its own (kind `statute`). It puts no priority entry on any other statement.
- No entry: „Die Gebührenschuld entsteht am 01.01. des jeweiligen Kalenderjahres …“ and „In den Fällen des § 3 Abs. 13 entsteht die Gebührenschuld mit Beginn des auf den Aufstellungstag folgenden Kalendermonats.“ (Munich 272 § 4, `ue8a66eee80d3`). The unit names no winner, so neither statement gets an entry; the condition „in den Fällen des § 3 Abs. 13“ says when the second holds.

**Typical slip:** an entry because two statements of one unit are about the same thing. Priority is filled only where the unit itself says which of two rules wins. Rules for different cases (the first year of use and later years) are kept apart by their conditions, and where a special rule stands beside a general one without such words, the coder does not rank them.

Two rules of the sample that contradict each other with no unit saying which wins are both kept and marked *unresolved* at adjudication; they are not scored.

### 4.8 Kind

What sort of statement it is. The kind names what is said of the subject, not what the statement happens to mention: „Die Gebühr je 770 l- und 1.100 l-Behälter beträgt pro Zugvorrichtung 277,00 Euro“ states a price, so it is a `fee`, although the price is that of a bin's equipment.

The schema mappings say per kind where a statement can go in each schema, and the family follows from the kind (4.9). Both need exactly one kind per statement. Take the first test that fits; the order runs from the narrower test to the broader:

| # | Kind | Test | Example |
|---|---|---|---|
| 1 | `product` | a catalogue entry: a product and its packaging | unit D2 |
| 2 | `waste-code` | a row of a code list, or an item classified by a code | „… der Abfallschlüssel 03 02 01* die Abfallbezeichnung „halogenfreie organische Holzschutzmittel“ …“ (unit C3, outside) |
| 3 | `statute` | a fact about a statute itself: title, dates, legal basis, how it relates to other rules | „… bleibt … § 17 Abs. 2 Kreislaufwirtschaftsgesetz (KrWG) unberührt“ |
| 4 | `definition` | what a term of the unit covers | „In München umfasst die Hausmüllentsorgung im Sinne der Hausmüllentsorgungssatzung Verwertungs- und Beseitigungsverfahren …“ |
| 5 | `fee` | an amount owed, or that something is free | „… 9,00 Euro/Sack“ |
| 6 | `route-conditional` | an item or material goes somewhere, under a condition or exception | the pilot areas of 271 § 5a (2) |
| 7 | `campus-place` | an item goes to a place on the campus | (no example outside the sample) |
| 8 | `route-stream` | an item or material goes into a bin or waste stream | „Wärmflasche → Restmülltonne“ |
| 9 | `route-place` | an item goes to a place, a service or an organisation | „Waffen → Polizeidienststelle“ |
| 10 | `site` | a fact of a place: address, opening hours, what it takes, how many containers | the recycling islands of unit A3 |
| 11 | `bin` | a fact of a bin type: size, colour, equipment, emptying rhythm | „Wertstofftonne der Stadt (gelb, Behälter mit den Volumen 120 Liter, 240 Liter und 1.100 Liter)“ |
| 12 | `service` | what a collection service offers and how to get it: what it takes, how often and where it runs, how to order it, where to bring things | „Sie hat die Aufgabe, den im Stadtgebiet anfallenden Hausratsperrmüll in ihren Annahmestellen oder an ihrem Sperrmüllabfuhrfahrzeug entgegenzunehmen“ (Munich 277 § 1) |
| 13 | `duty` | what a party must, may or must not do, and nothing above fits; advice the city owes belongs here | the two duties of 277 § 9 |

A statement that fits none gets `other` with a note saying what it is (for example „Der Abfall geht mit Übergabe … in das Eigentum der Stadt über“, Munich 270 § 5). Each `other` gets a row in the schema mappings before they are frozen.

A sentence on how a fee is charged that names no amount is also `other`, with a note saying what it is: „Die Gebühren werden innerhalb eines Monats nach Erhalt des Gebührenbescheides zur Zahlung fällig“ (Munich 276 § 4, `u63a27fbd94f3`; note "when a fee is due"). Whether such statements get a kind of their own is ruled on when the codebook is revised.

**Typical slip:** `statute` for a rule that stands in a statute. `statute` is for a fact about the statute itself: „Andere Straf- und Bußgeldvorschriften, insbesondere § 326 Abs. 1 StGB und § 69 KrWG bleiben unberührt“ (Munich 271 § 13, `u543fd55cd28e`). „Die benutzungspflichtigen Hausmüllbesitzer*innen im Sinne des § 3 Abs. 2 haben den Hausmüll … der Städtischen Hausmüllentsorgung zu überlassen“ (Munich 271 § 4, `u71c100881f63`) stands in the same statute and is a `duty`.

**Second kind.** Where the earlier test is the narrower one, it is simply right and nothing else is written: a route under a condition is still a route, and a fee that has to be paid is still a duty. For some pairs neither test is narrower, and which comes first is a convention. Two such pairs are known. For both, the schema mappings give the two kinds different levels in at least one schema, so the order could move a coverage figure:

| Pair | A statement that fits both |
|---|---|
| `site` and `service` | what a service takes or offers at a place |
| `service` and `duty` | a task of the city: what its service offers is also what the city must do („Sie hat die Aufgabe, … entgegenzunehmen“, Munich 277 § 1) |

A statement that fits both tests of such a pair gets the earlier one as its kind and the later one as its **second kind**. A coder who hesitates between two kinds outside these pairs writes the second one down too, with a note; the pair is ruled on when the codebook is revised after the calibration.

Only the kind picks the row of the mappings and the family. A program counts the statements whose second kind would give another level in a schema or another family, and coverage is reported both ways for them.

The second coder writes the kind by the same tests without seeing the author's, and writes no second kind (section 8).

### 4.9 Family

One per statement. It follows from the kind and is set by a program:

| Family | When |
|---|---|
| outside | the coder marked it outside (section 3) |
| campus | the scope is the campus, whatever the kind |
| routing | a route, `site`, `service`, `product` |
| regulatory | `fee`, `duty`, `bin`, `definition`; `waste-code` without a star |
| hazardous | `waste-code` with a star |
| temporal | `statute` whose object is a date |
| law | every other `statute` |

The question family *cross-jurisdiction conflict* has no statements of its own: it pairs two statements of different cities on one matter.

### 4.10 Tags

What a question on the statement could test. Any number per statement.

| Tag | Set when | By |
|---|---|---|
| rule | the modality is filled, or the kind is `fee` | program |
| fact | everything else | program |
| temporal | the validity is filled, or the family is temporal | program |
| exception | the condition or exception is filled | program |
| conflict | the priority is filled, or the statement itself says which rule applies or stays in force | program, the second part by the coder |
| number | the object or the condition holds an amount, a count or a limit | program |
| multi-hop | the statement cannot be answered from its own unit | coder |
| hazardous | the unit itself marks the item as hazardous waste: a code with a star, or the words „gefährlich“, „Schadstoff“, „Problemmüll“ | coder |
| jurisdiction | the statement rules one of the ten matters all three cities rule (compulsory connection, exemptions, bins, electrical waste, hazardous waste, recycling centres, fee debtors, entry into force, disruptions, bulky waste), so a question can set two cities side by side; the note names the other city's unit where the coder knows it | coder |

*Multi-hop* covers five cases:
1. a reference to a section or law outside the unit („… gilt nicht für die Fälle des § 3 Abs. 5 Sätze 3 ff.“);
2. a code row whose group heading stands in the previous unit;
3. a code with a star: what the star means stands in § 3 AVV;
4. an item whose hazard is known only from another unit;
5. a catalogue statement: „carton“ says nothing about the bin; that needs an A-to-Z row.

Not multi-hop: a reference to another sentence or paragraph of the same unit, and a citation that only names the legal basis of the unit's own statute.

Examples for the ticks set by hand:
- *hazardous,* ticked: „Chemikalien → Wertstoffhof Nord;Wertstoffhof West;Schadstoffsammlung“ (student list, `u123304ed3c3c`): the row itself says „Schadstoff“. Also „Problemabfälle im Sinne dieser Satzung sind getrennt erfasste, schadstoffhaltige Abfälle …“ (Munich 277 § 2, `ue94f3e7f47d5`). Not ticked: „Batterien → Recyclingzentrum“ (`u0a06de0db540`): the row does not say so, and what the reader knows about batteries does not count (it is case 4 of multi-hop where another unit marks the item).
- *jurisdiction,* ticked: „… ist eine öffentliche Einrichtung der Stadt mit Anschluss- und Benutzungszwang“ (Munich 271 § 1, `u5b7126c880fa`): compulsory connection is one of the ten matters. Not ticked: the tow-bar fee of 5.2; the amount of a fee is none of the ten.
- *multi-hop,* ticked: „In den Fällen des § 3 Abs. 13 entsteht die Gebührenschuld …“ (Munich 272 § 4): § 3 Abs. 13 stands in another unit. Not ticked: a sentence that leans on the sentence before it in the same unit (G9).
- *says which rule applies* (the hand-set part of conflict), ticked: „§ 7 Abs. 2 Satz 3 der Hausmüllentsorgungssatzung bleibt unberührt.“ (Munich 272 § 4).

**Typical slips:** *multi-hop* because the statement would take several steps in a graph (the tag is about units, not about graphs); *jurisdiction* because the rule is a city's rule (every statute's rule is).

The second coder ticks every tag by hand from the unit and the sentence, without seeing the author's tags.

### 4.11 Flags

Three, one value each (evidence decision, BE-06). In the coding sheet an empty cell means explicit, and unambiguous; only the exception is picked from the list.

**Explicit or interpreted.** *Explicit:* every part of the statement stands in the unit's words, cells or headers; resolving a pronoun or a reference inside the unit is ordinary reading and stays explicit. *Interpreted:* the reader supplied a part.
- Explicit: „In München sind für die Wertstoffinsel Grimmeisenstraße 20 eingetragen: Altkleider 1.“
- Interpreted: "At Grimmeisenstraße 20 stands one container for used clothes." The unit does not say what the number counts. By G7 the statement is written the first way, so *interpreted* should be rare.

**Unambiguous or ambiguous.** *Ambiguous:* the passage reads two ways, and the two readings would give different statements (G10).
- Ambiguous: line 9 of unit E5.
- Unambiguous, although long: „Auf Antrag … werden 770 l- und 1.100 l-Behälter aus Kunststoff mit einer Zugvorrichtung zur Verfügung gestellt“.

**Corroborated or single-source.** Not read off the unit. *Corroborated:* an independent second source of class A to C in the sample or the official lists states the same. A copy is not independent: the student list that copies the FES A-to-Z corroborates nothing. Set in the authority pass and checked by both coders against the second source.

### 4.12 Tier

Derived by a program; no coder sets it.

| Source class of the unit | Flags | Tier |
|---|---|---|
| A (federal or state law) or B (city statutes, binding campus rules) | explicit, unambiguous | **core** |
| C (operators' guidance: A-to-Z lists, pages, site lists) | explicit, unambiguous, corroborated | **core** |
| C | explicit, unambiguous, single-source | supporting |
| any | interpreted, unambiguous, corroborated | supporting |
| D (student lists, the product catalogue) | explicit, unambiguous, corroborated by A to C | supporting |
| D | single-source, and no source of class A to C exists for that kind of fact (campus routes and places, product packaging) | supporting, marked "only source" |
| D | single-source, where a source of class A to C exists for that kind of fact | excluded |
| any | interpreted and single-source | excluded |
| any | ambiguous | excluded |

Coverage and populatability are scored on the core tier; the supporting tier is reported beside it.

### 4.13 Anchor

The exact words of the unit the statement rests on, copied, not retyped: one passage for running text, the row or rows for a table. A program finds them in the unit and stores the position. A statement whose anchor is not found word for word in its unit is sent back.

- Running text: „Auf Verlangen der Stadt haben sich die Anlieferer an allen Annahmestellen auszuweisen“
- Table: the row „awm_container.547,,,2,dsd@wittmann.de,1,1,2,…,Mittlere-Isar-Str. 1,…“

**Typical slip:** the whole paragraph as the anchor of each of its statements. Every statement gets only the passage it rests on.

## 5. Worked units

The scope is the place where the rule holds, taken from the unit's head („Gilt für: München“) and written as that place's code from 4.3: `09162000` is München, `06412000` Frankfurt. It says nothing about the item; the item is the subject.

### 5.1 Munich 277 § 9, duty to give information (`u422f2439a6b0`)

The unit is the one sentence quoted under G2.

1. **„In München haben sich nach der Hausratsperrmüll-, Wertstoff- und Problemmüllsatzung die Anlieferer auf Verlangen der Stadt an allen Annahmestellen auszuweisen.“**
   Anlieferer · haben sich auszuweisen · an allen Annahmestellen. Scope `09162000` (München), modality must, condition „auf Verlangen der Stadt“, kind `duty`. Explicit, unambiguous.
2. **„In München haben nach der Hausratsperrmüll-, Wertstoff- und Problemmüllsatzung die Anlieferer auf Verlangen der Stadt an allen Annahmestellen alle Auskünfte zu erteilen, die für eine geordnete Entsorgung der Stoffe erforderlich sind (z. B. Auskunft über Herkunft, Menge, Zusammensetzung der angelieferten Stoffe).“**
   Anlieferer · haben zu erteilen · alle Auskünfte, die für eine geordnete Entsorgung der Stoffe erforderlich sind. Same scope, modality, condition and kind.

Derived: family regulatory; tags rule, exception.

### 5.2 Munich 272 § 3 (16), tow bar for large bins (`u21c9bc8560f5`)

> „(16) Auf Antrag der bzw. des Gebührenschuldner*in werden 770 l- und 1.100 l-Behälter aus Kunststoff mit einer Zugvorrichtung zur Verfügung gestellt (§ 5 Abs. 2 Satz 9 Hausmüllentsorgungssatzung). Die Gebühr je 770 l- und 1.100 l-Behälter beträgt pro Zugvorrichtung 277,00 Euro.“

1. **„In München werden nach der Hausmüllentsorgungsgebührensatzung auf Antrag der bzw. des Gebührenschuldner*in 770 l- und 1.100 l-Behälter aus Kunststoff mit einer Zugvorrichtung zur Verfügung gestellt (§ 5 Abs. 2 Satz 9 Hausmüllentsorgungssatzung).“**
   770 l- und 1.100 l-Behälter aus Kunststoff · werden zur Verfügung gestellt · mit einer Zugvorrichtung. Scope `09162000`, modality empty (no must, may or must not in the words), condition „auf Antrag der bzw. des Gebührenschuldner*in“, kind `bin`, tag multi-hop (the rule behind it stands in another statute).
2. **„In München beträgt nach der Hausmüllentsorgungsgebührensatzung die Gebühr je 770 l- und 1.100 l-Behälter pro Zugvorrichtung 277,00 Euro.“**
   Zugvorrichtung je 770 l- und 1.100 l-Behälter · Gebühr beträgt · 277,00 Euro pro Zugvorrichtung. Scope `09162000`, modality empty, kind `fee`. One statement for both sizes (G3).

Derived: family regulatory for both; tags fact, exception for the first; rule, number for the second.

### 5.3 Munich 271 § 5a (2), packaging and the pilot areas (`u3c290690cb1f`)

The sentences of the paragraph give seven statements. Four of them:

1. **„In München sind restentleerte Verkaufsverpackungen im Sinne des VerpackG z.B. aus Kunst- und Verbundstoffen, Metall und Glas in das von den Systemen (vgl. § 3 Abs. 16 VerpackG) vorgesehene Erfassungssystem (öffentliche Wertstoffinseln) zu verbringen.“**
   Scope `09162000`, modality must, kind `route-place`, tag multi-hop.
2. **„In München sind im Rahmen des Pilotversuchs der Stadt zusammen mit den Systemen (2024 bis 2026) restentleerte Verkaufsverpackungen aus Kunst- und Verbundstoffen und Metall in den Pilotgebieten Allach und Schwabing-Mitte der gelben Tonne der Systeme zuzuführen.“**
   Scope `09162000`, modality must, condition „in den Pilotgebieten Allach und Schwabing-Mitte“, validity from 2024 until 2026, priority: wins over statement 1, written in this unit („Abweichungen von Satz 1 …“). Kind `route-conditional`.
3. **„In München sind im Rahmen des Pilotversuchs der Stadt zusammen mit den Systemen (2024 bis 2026) restentleerte Verkaufsverpackungen aus Kunst- und Verbundstoffen und Metall im Pilotgebiet Lehel den gelben Säcken der Systeme zuzuführen.“** The same pattern with its own target, so its own statement (G4).
4. **„In München ist nach der Hausmüllentsorgungssatzung die Einrichtung eigener Erfassungssysteme für Verkaufsverpackungen aus privaten Haushalten auf anschlusspflichtigen Grundstücken untersagt.“**
   Scope `09162000`, modality must not, kind `duty`.

The other three: the two further pilot areas with their targets, and the sentence that the pilot areas are the streets listed in annexes 1 to 6 (kind `definition`, tag multi-hop: the lists stand in the annexes).

### 5.4 Tables and the catalogue

- **Site list, unit A3** (`u6678277ee324`): „In München sind für die Wertstoffinsel Grimmeisenstraße 20 eingetragen: Altkleider 1.“ Wertstoffinsel Grimmeisenstraße 20 · eingetragen · Altkleider 1. Scope `09162000`, kind `site`. The row gives two more statements (lvp 2; glass with its three counts). 49 statements from 20 rows.
- **A-to-Z list, unit C2** (`u7b346cf958ae`): „In Frankfurt gehören Waffen zur Polizeidienststelle.“ Waffen · gehört zu · Polizeidienststelle (the predicate of a list row is fixed, G12). Scope `06412000`, modality empty, kind `route-place`. All 18 statements of the unit repeat rows of the FES list word for word (`same_as`).
- **Catalogue, unit D2** (`ud6fa158d04e4`): „Die Verpackung von „La Roche-Posay Lipikar Surgras Pain Physiologique anti-déssèchement“ (La Roche-Posay, 150 g, Barcode 3433422404533) ist „carton“.“ Scope `none`, kind `product`, tag multi-hop.

### 5.5 The usual slips, on one statement

The fee sentence of 5.2, once with the slips a first coding tends to make and once as it should stand:

| Slot | Slip | Right | Rule |
|---|---|---|---|
| Sentence | „Die Gebühr je 770 l- und 1.100 l-Behälter beträgt pro Zugvorrichtung 277,00 Euro.“ | „In München beträgt nach der Hausmüllentsorgungsgebührensatzung die Gebühr je 770 l- und 1.100 l-Behälter pro Zugvorrichtung 277,00 Euro.“ | place and statute (G9) |
| Subject | Die Gebühr | Zugvorrichtung je 770 l- und 1.100 l-Behälter | what the question asks about (4.2) |
| Predicate | beträgt pro Zugvorrichtung | Gebühr beträgt | the verb with its noun, no qualifier (4.2) |
| Object | 770 l- und 1.100 l-Behälter 277,00 Euro | 277,00 Euro pro Zugvorrichtung | the answer: the amount with its unit (4.2) |
| Modality | must | empty | no word of duty (4.4) |
| Kind | `statute` | `fee` | what is said, not where it stands (4.8) |
| Tags | multi-hop, jurisdiction | none | 4.10 |
| Anchor | both sentences of the paragraph | the second sentence | 4.13 |

## 6. Checking a drafted statement

Every draft is read against its unit and gets one code.

| Code | Meaning |
|---|---|
| **accept** | says exactly what the unit says, at the right grain, every slot right |
| **edit** (author only) | the right statement with a slot or the wording corrected; the slot is named |
| **reject: not in the unit** | the unit does not say it |
| **reject: wrong value** | a number, date, name or route differs from the unit |
| **reject: wrong part** | scope, modality, condition, validity or priority is wrong or missing; the part is named |
| **reject: wrong grain** | it should be split (G2, G4) or merged (G3) |
| **reject: duplicate** | the same statement stands twice in the unit |
| **reject: adds or changes** | it resolves an abbreviation or an ambiguity, drops a hedge, widens or narrows the rule, or says more than the unit (G7, G8, G10) |
| **missing** | a statement the unit holds and no draft has; the checker writes it |

The second coder gives accept or reject with the reason, writes the kind (4.8), ticks the tags (4.10) and sets the flags (4.11). The second coder does not edit.

## 7. Questions

### 7.1 What a question carries

| Field | Values |
|---|---|
| Wording | German; names its city or level; a citizen or a clerk could ask it; no word of any schema |
| Required statements | the ids of the statements without which the answer cannot be derived, and no others |
| Group (cluster) | the questions that need exactly the same statements; at most four, one per answer type (linkage decision, BE-16) |
| Family | routing, regulatory lookup, temporal validity, cross-jurisdiction conflict, legal provisions, hazardous chains, campus |
| Archetype | by the rule of 7.2, with the further ones that apply as secondary |
| Complexity class | the number of required statements: 1, 2, 3 or more |
| Answer type | set of names, yes or no with witness, count, value |
| Answer | the canonical answer in the words of the statements; for yes or no also the witness |
| Predicted answers | per required statement: the answer when that statement is missing, and when its value is changed |
| Empty-eligible | yes only in the negation family (7.4) |
| Structure- or text-answerable | 7.5 |
| Bucket | development, held-out, canary; the mark "touches development or pilot" where one side of a cross-city question is such a unit |
| Authoring method | repaired seed, template, drafted, manual |

### 7.2 The archetype rule

Derived from the required statements, not judged (taxonomy decision, BE-14). Go down the list and take the first that applies; the others that apply are kept as secondary.

| # | Archetype | Applies when |
|---|---|---|
| 1 | numeric threshold | the answer depends on comparing a number or date in the question with an amount, count, limit or date in a required statement |
| 2 | cross-modality join | the required statements come from two or more kinds of source (running text, tables with categories, number tables, catalogue) |
| 3 | aggregation, counting or negation | the answer type is a count, or a "no" that rests on absence |
| 4 | cross-jurisdiction conflict and norm hierarchy | the required statements have two different scopes, or one carries a priority |
| 5 | contextual or jurisdictional filter | a condition or exception of a required statement decides the answer; or the question asks for the rule of one place on a matter tagged *jurisdiction* |
| 6 | multi-hop chain | two or more required statements linked through a shared item, place, code or reference |
| 7 | single-hop lookup | one required statement and nothing above |

A "no" whose witness gives a different value of the same property (a closed list of dates, a stated period, a stated colour) rests on an excluding statement, not on absence. It is not a negation question.

### 7.3 Answers and witnesses

- A set of names and a value are never empty; a count is at least 1 (answer-form decision, BE-17).
- Every yes or no has a witness: for "yes" the statement that governs, for "no" the statement that forbids or excludes. A bare yes or no does not exist in the catalogue.
- A routing answer earns credit when it names at least one route of the answer and none outside it.
- A value that earns no credit counts only as the answer given, not when it is named in an explanation or a negation. Matching is by whole word.

### 7.4 The negation family

The only place where an empty answer, a count of 0 or a "no" without a forbidding statement is correct. A question belongs to it only if no statement of the sample answers it positively and none excludes it. It is marked empty-eligible.

### 7.5 Structure- or text-answerable

*Structure-answerable:* the answer is a name, a set, a number, a date or a yes or no that follows from the slots of the required statements. *Text-answerable:* the answer is a passage that cannot be reduced to those, such as how to pack something or what a duty consists of.

- Structure: „Wie hoch ist in München die Gebühr für eine Zugvorrichtung an einem 1.100-l-Behälter?“ (277,00 Euro)
- Text: „Welche Auskünfte muss ein Anlieferer in München an einer Annahmestelle auf Verlangen geben?“

### 7.6 The three checks of the second coder

For every question, from the required statements alone and without seeing the author's entries:

1. **Archetype:** derive it by 7.2 and write it down.
2. **Answer:** derive the answer and, for yes or no, the witness.
3. **Predicted answers:** for each required statement, what the answer becomes without it and with its value changed.

Plus one judgement: is the question clear, with one reading, and answerable from the required statements and nothing else. A question that fails is taken out and counts against the target of its group (BE-11).

## 8. Agreement and adjudication

- **Calibration:** about 30 statements and 50 questions, spread over modality, scope and tier, coded by both. Both judge the same drafts at the same time, each without seeing the other's entries; the second coder gets them without kind, tags, flags and notes, and the questions without archetype, answer and predicted answers. Where the author changes the text of a draft, the second coder has coded the old text: such lines are listed apart and only the verdict on them is compared. The codebook is revised from the disagreements.
- **Reported:** percent agreement and Krippendorff's alpha per slot with fixed values: accept or reject, the kind, each tag, each of the three flags, the tier, the archetype. Per kind of source. No single figure over all slots.
- **Kind:** agreement is counted on the kind. A case where the second coder's kind is the author's second kind is listed apart, as a disagreement about the order of the tests and not about the statement.
- **0.80 is the target, not a gate.** A slot below it gets its definition revised and the calibration set coded again. No item is dropped for disagreement.
- **Every disagreement** is decided by the author and logged with item, slot, both codings, the decision and the reason. Statements from law and statutes (classes A and B) are checked once more against the provision they cite.

## 9. Decided by the author on 14 December 2026

The points of this version that no earlier decision had fixed.

1. **Tags and the marks of the sizing annotation are one list** (4.10): fact, rule, temporal, jurisdiction, exception, conflict, multi-hop, number, hazardous. A repeat is the field `same_as`, not a tag.
2. **Six of the nine tags are derived by a program** from the slots; the author ticks three by hand. The second coder ticks all nine by hand, so agreement is still measured.
3. **The family follows from the kind** (4.9) and is not chosen. What a service offers and how to get it is routing; what a party must do is regulatory.
4. **The kind is the first test that fits, and a second kind is written down where another test truly fits** (4.8). The order runs from narrower to broader. Two pairs are named where it is only a convention (`site` and `service`, `service` and `duty`). A program reports for how many statements the second kind would change a level or the family, and coverage is shown both ways for them. Agreement is counted on the kind; a case where the second coder's kind is the author's second kind is listed apart. A statement that fits no test gets `other`, and each `other` gets a row in the schema mappings before they are frozen.
5. **A row of a list carries no modality unless its words do, and no modality and "must" are different values everywhere** (4.4). The key says only what the unit says, and the comparison is exact in every schema. What the route pattern of a schema holds is said in its mapping: a plain route (rule M5 of the schema mappings).
6. **„Darf nur“ counts as must;** „soll“ and „Bitte …“ count as must with the word kept (4.4).
7. **The scope codes of 4.3.** A district, a pilot area or a street is not a scope; it goes into the condition.
8. **Catalogue statements have the scope `none`** (4.3): a catalogue unit names no place.
9. **Dates are written as the unit states them,** and a program builds the intervals (4.6). The version date of a cited law is not a validity.
10. **The archetype rule as worded in 7.2.** Naming a city alone does not make a filter question; it does where the matter is tagged *jurisdiction*.
11. **A question may need supporting-tier statements,** marked as such. Campus statements are never core, so the campus family could not exist otherwise.
12. **Table units are coded by hand row by row.** A program may lay the rows out as a grid so that nothing is retyped; it writes no statement.
13. **The original of a repeat** is the unit that comes first in the fixed run order; every later one points to it (`same_as`).
14. **The tag *hazardous* rests on the unit alone** (4.10). An item whose hazard is known only from another unit gets *multi-hop*.
15. **Waste codes without a star and their headings are regulatory,** not law (4.9).
16. **Several values are one statement** if one question asks for them together, and separate statements if each answers a question of its own (G4).

The calibration set is taken from development units, not from the units the author codes by hand first.

### Added on 15 December 2026, after a trial of the hand coding

The author coded one development unit as a trial before the hand coding began. Five points were decided from it, and two wordings were made plain.

- **How a fee is charged** (section 3): a sentence on advance payments, the notice or due dates is inside when it says what the fee debtor pays or when, and outside when it only says which office acts.
- **An empty flag means explicit, and unambiguous** (4.11); only the exception is picked.
- **The scope is written on the first line of a coding sheet** (4.3); an empty cell means the same as the line above.
- **An empty inside-or-outside cell means inside** (G15); only „outside“ is picked.
- **The predicate of a row of an A-to-Z list is always „gehört zu“** (G12, 4.2), as the other tables have one fixed predicate each; only a row whose own words hold a verb keeps that verb.
- **Made plain, no new rule:** how subject, predicate and object are found (4.2: two shapes, a thing with a value, or someone who must, may or must not do something); that what a passage is about is named again in every statement, and that this is neither multi-hop nor interpreted (G9, 4.10).
- **Examples and typical slips** were added to the rules that had none (G1, G2, G6, G7, G9, G12, G14, section 3, 4.2, 4.4, 4.7, 4.8, 4.10, 4.13, and 5.5). With them: a row of an A-to-Z list is inside as it stands (section 3); a sentence on how a fee is charged that names no amount is `other` until the revision (4.8); the note on the other city's unit under *jurisdiction* is filled only where the coder knows it (4.10).

### Added on 16 December 2026, before the calibration

- **The notice counts** (section 3): a sentence on how a fee is charged is also inside when it says by which notice the fee debtor is charged. The ruling of 15 December had left this case open.
- **The calibration is coded in parallel** (section 8): both coders judge the same drafts at the same time. For the answer key itself the second coder gets the statements after the author's check.

## 10. Not in this version

- The rules for the audits of run output (matcher, supportedness, fixtures, traces), due before 29 December. Among them: how a statement counts whose object is a set of routes of which a graph holds only some (raised on 15 December 2026; for a question the rule exists, 7.3).
- The coding of the preservation sample.
- The question templates per archetype and answer type; they are written once statements exist.
- The table of equal names (equivalence table) and the field names of the record format.
- The scope code of the canary town.
