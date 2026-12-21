## Reply form

Reply with one JSON object and nothing else: no words before or after it and no code fence.

```
{
  "statements": [
    {
      "inside": true,
      "anchor": "…",
      "sentence": "…",
      "subject": "…",
      "predicate": "…",
      "object": "…",
      "scope": "09162000",
      "modality": "must",
      "condition": null,
      "valid_from": null,
      "valid_until": null,
      "priority": null,
      "kind": "duty",
      "second_kind": null,
      "note": null
    },
    {
      "inside": false,
      "anchor": "…",
      "sentence": "…"
    }
  ],
  "unit_note": null
}
```

One record per statement, in the order of the unit.

- `inside`: true or false, by section 3. A statement outside the population carries only `inside`, `anchor` and `sentence` (G15).
- `anchor`: the words of the unit the statement rests on, copied character by character (4.13).
  - Running text and catalogue entries: the passage itself, not the whole paragraph. A line break inside the passage may be written as one space. A hyphen at a line end, the spelling and any typing error stay as they are.
  - A row of a table: copy the row from its first character up to and including the cell that names the item, the code or the place, and at least its first 30 characters. The rest of the row need not be copied; a program completes it.
  - Several statements from one passage or row repeat the anchor.
- `sentence`: by section 2 and 4.1.
- `subject`, `predicate`, `object`: by 4.2.
- `scope`: one of `DE`, `DE-HE`, `DE-BY`, `DE-BE`, `06412000`, `09162000`, `11000000`, `06412000/FRA-UAS`, `none` (4.3). It is written on every record.
- `modality`: `must`, `may`, `must not`, or null where the words carry none (4.4).
- `condition`: the condition or exception in the unit's words, or null (4.5).
- `valid_from`, `valid_until`: as the unit states them, or null (4.6).
- `priority`: which rule this statement wins over and where that is written, or null (4.7).
- `kind`: one of `product`, `waste-code`, `statute`, `definition`, `fee-charging`, `fee`, `route-conditional`, `campus-place`, `route-stream`, `route-place`, `site`, `bin`, `service`, `duty`, or `other` (4.8). With `other`, `note` says what the statement is.
- `second_kind`: only where 4.8 asks for one, else null.
- `note`: null, or one short English sentence where a reader of the draft needs it: why `other`, a value that looks wrong and was kept, a doubt between two readings.
- `unit_note`: null, or one short English sentence about the unit as a whole, for example why it gives no statement. A unit that gives no statement has an empty list.

Not part of the draft: the tags (4.10), the flags (4.11), the family, the tier, the field `same_as` and any record id. The coder sets the tags *multi-hop*, *hazardous* and *jurisdiction* and the two flags by hand, and a program derives the rest.

An empty slot is null, never an empty string. Text taken from the unit stays German.
