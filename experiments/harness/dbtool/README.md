# Database tool of the experiment harness

The agent's one way to its graph store. The agent writes Cypher (property-graph cells) or SPARQL (RDF cells) itself. The store runs the statement, the tool gets from the store **only what the statement changed**, hands those changes to the validator, and keeps or undoes them. There is no parser for the query languages and no copy of the graph.

**Status: 28 November 2026. Both sides work and are tested, also with Thesis B's validator (0.3.0) as the checker: the property-graph side against Neo4j 5.26, the RDF side against Fuseki 6.2.0. Both carried the pilot of 23 and 24 November in the pilot bundle ([`deploy/pilot`](../../../deploy/pilot/README.md)), which offers the tool to an agent framework as `cypher` or `sparql` per cell. New on 28 November and tested against the stores, but not yet run through the agent framework: the snapshot and hash of the graph when a unit closes, the restore to a snapshot, and the count a checker may ask for "at most one".**

```bash
podman-compose -f deploy/harness/podman-compose.yml up -d            # the stores: Neo4j with the commit hook enabled, Fuseki with the logged dataset
python -m pytest experiments/harness/dbtool/tests -q                 # 69 tests: 34 against Neo4j, 35 against Fuseki
PYTHONPATH=experiments/thesis-b python -m pytest experiments/harness/dbtool/tests -q   # 19 more, with Thesis B's validator (8 and 11)
HARNESS_NEO4J_PASSWORD=harness_dev HARNESS_FUSEKI_PASSWORD=harness_dev \
    python experiments/harness/dbtool/serve.py experiments/harness/dbtool/cells.example.json
```

A store that is not running skips its tests. `HARNESS_FUSEKI_ENDPOINT` and `HARNESS_FUSEKI_LOG` point the RDF tests at another Fuseki and its change log.

## What the agent sees

One tool per cell, in the cell's own language: `cypher(statement, parameters, passage, locator, id)` or `sparql(statement, passage, locator, id)`. Reading and writing go through the same tool.

- `statement`: one statement. It runs as one transaction: all of it is stored, or nothing. In SPARQL that is one request, which may hold several operations separated by `;`.
- `parameters` (Cypher only): values for `$name` in the statement, so that a bulk insert is one statement with a list (`UNWIND $rows AS row ...`). SPARQL has no parameters; a call that sends some gets an `error` that says so.
- `passage`: the passage of the unit the write rests on, with an optional `locator` (section, row). Kept in the record, never a reason for a rejection.
- `id`: the tool names every write at its first attempt and returns the name with the answer. The agent sends it back only with a corrected statement, which marks it as a retry.

| Answer `status` | Meaning |
|---|---|
| `result` | a statement that only reads: `rows`, `row_count`, `truncated` (at most 200 rows by default) |
| `stored` | the changes are in the graph: counts of what was `created`, `changed`, `deleted` |
| `rejected` | the validator found faults; `message` names all of them, one per line; nothing was stored |
| `already_present` | a writing statement that changed nothing, for example a `MERGE` that found everything; on the property graph also a statement that would create an exact copy of what the graph holds (below) |
| `error` | the store could not run the statement; `message` is the store's own text |
| `refused` | a command that changes the schema or the set-up of the store, or in SPARQL leaves the one graph of the cell; not passed on |

On the RDF side `stored` also counts the change in triples (`triples: {added, removed}`), next to the same counts of nodes and relationships. A row of a reading SPARQL statement shows an IRI as `<iri>`, text as text, a whole number, a number and a truth value as such, any other typed value as `{"value", "datatype"}` and text with a language as `{"value", "lang"}`; `ASK` answers one row `{"ask": true}`, `CONSTRUCT` and `DESCRIBE` one row per triple.

## From inside the workspace: `run_query`

A script the agent writes reaches the tool through [`client/run_query.py`](client/run_query.py), a function and a shell command with the same parameters and the same answers as the tool call. Both end at the same address, so every statement goes through the same check and into the same record. Since draft 0.9 of the prompt texts (4 December 2026) the construction text tells the agent that it exists; `run_query --help` shows how to use it, with placeholders instead of statements, so that the help names no word of the domain and fits both database types.

```python
from run_query import run_query
answer = run_query("<statement that writes>", parameters={"rows": rows}, passage="the words of the unit")
```

```bash
run_query --passage '...' --param rows='[{"a": 1}]' '<statement>'
```

The file needs only the standard library. In the workspace image (`../workspace/`) it goes on the Python path and, as `run_query`, on the shell path. `RUN_QUERY_URL` is the address of the cell's tool; `RUN_QUERY_KEY` its key. A cell with a key (`tool_key_env` in the configuration) answers only calls that carry it, so a workspace reaches its own cell and no other. The agent does not get the store's own address.

**Which way a call came.** The MCP wrappers send `X-Tool-Via: connector`, `run_query` sends `X-Tool-Via: workspace`, and the tool writes it into every entry of its record as `via` (`unmarked` for a call with neither). `lane/check_records.py` holds the agent's tool calls against the `connector` entries and counts the `workspace` entries apart, so the two records still match call for call when an agent uses a script.

## How a write is checked (Neo4j)

A commit hook in the store (an APOC trigger in the phase `before`) posts the elements a transaction created, changed and deleted to the tool, while the transaction is still open. The tool hands them to the checker. If the answer is "reject", the trigger raises and Neo4j undoes the transaction.

- The cost is proportional to the change, not to the graph.
- A statement that only reads never reaches the checker.
- The store checks every write, whichever way it arrives. A write that did not come through the tool is undone and recorded as `unattributed_write`.
- If the tool is down or the checker fails, nothing is stored.
- **The hook itself is watched.** The store reads its hooks once a second, and right after a hook was removed and installed again it can be without one for a moment. On 15 November one write got through unchecked that way. Since then: the tool counts as ready only after the hook has answered without a gap for three such intervals (`GET /health` says `starting` until then); every unit opens only after the hook was seen working; and when the store's own counters say a statement changed something but the hook was not called, the tool records `hook_missing`, tells the agent that the harness has a fault, and runs nothing more in that unit. A unit with a `hook_missing` record is invalid and has to be repeated from the state before it.

Needs `apoc.trigger.enabled=true` and, because the store calls the tool, a store that can reach the tool's address (`deploy/harness/` runs Neo4j on the host network, bound to localhost).

## How a write is checked (Fuseki)

Fuseki has no hook before the commit. The cell's dataset is a logged dataset ([`deploy/harness/fuseki/cell.ttl`](../../../deploy/harness/fuseki/cell.ttl)): after every update the store appends one block to a change log, with the triples the update added and removed. The tool ([`fuseki_cell.py`](fuseki_cell.py)) runs the statement, reads its block, hands the changes to the checker, and on a rejection takes them out again through the store's patch endpoint. It then reads the block of that undo and compares: the graph has to be exactly as before, blank nodes included.

- The cost is proportional to the change, not to the graph. Measured on this machine (22 November 2026): about 145 to 170 ms for a stored statement, which is what the store alone needs for a commit (143 to 159 ms); about 270 to 305 ms for a rejected one, which is two commits; about 0.2 s for 500 nodes in one statement and 0.6 s for 2,500 nodes (10,000 triples). With 200,000 triples in the graph a small statement took 177 ms and opening a unit 149 ms.
- A statement that only reads never reaches the checker and leaves no block.
- **The check comes after the store has taken the write.** Between a write and its undo the graph holds the rejected triples. One statement runs at a time per cell, and the agent has neither the store's address nor its login.
- **The tool keeps its own list of the graph.** The log also names a triple that was already there and the removal of one that was not, so only the tool's list tells what really changed (nothing changed = `already_present`). The list is rebuilt from the log when the tool starts, and before every unit its size is compared with the store's own count.
- **Numbers are kept by value.** The store (TDB2) keeps whole numbers, decimals, floating-point numbers, truth values and moments in time by their value and gives them back in its own spelling: `2.50` comes back as `2.5`, `05` as `5`, `"1"^^xsd:boolean` as `true`. The tool's list, `changes`, the record and the hashes use one normal form per value (`normal_form`). A value that is not a valid form of its datatype stays as written, and so does text. **This is a property of the RDF arm: a number written as a number does not keep its spelling.**
- **A write that did not come through the tool** shows as a block no statement accounts for. The tool finds it before the next statement, before the next unit and at its start, takes it out and records `unattributed_write`. Unlike on Neo4j, such a write is in the graph until then.
- **A mark beside the records** (`<log_dir>/<cell>.settled`) says up to where the log has been dealt with. A block behind the mark at the start of the tool is a write nobody judged (the tool died between a write and its verdict, or something wrote while it was down) and is taken out. Without a mark the whole log is taken as kept, with a warning.
- **In place of the hook check:** before every unit the tool sends the store an update that changes nothing and has to find its empty block in the log. A tool that reads another file than the store writes, or a store that does not log, opens no unit. If a statement ever leaves no block, an undo does not go through, or the tool itself fails after the store has taken a statement, the cell shuts for that unit as on the Neo4j side (`log_missing`, `undo_failed`, `tool_fault`).
- Named graphs stay empty: the check on the text refuses `GRAPH`, `FROM`, `WITH` and `USING`, and a statement that writes into one after all is taken out again.

Needs the dataset's change log as a file the tool can read (a shared folder or volume), and the endpoints `sparql`, `update` and `patch` on the dataset. Dataset, log and mark belong together: to empty a cell, stop Fuseki and delete all three.

## The handover point for the validator

A checker is an object with one method, `check(changes, lookup) -> list of faults`; each fault has `rule_id`, `element`, `expected`, `found`. It may also keep a list `observations` of what it counted without rejecting, and offer `not_checkable()`; both go into the record of the write. [`checker.py`](checker.py) describes `changes`: the nodes and relationships the statement created or changed, in their state after the statement, with every node a relationship touches under `ends`, and the ids of what it deleted. `lookup.find(label, property, value)` returns what was in the graph before the statement.

**`lookup.relation_count(key, type)`** (28 November, asked for by Thesis B on 25 November for "at most one") returns how many relationships of that type leave the node `key` in the graph before the statement, **not counting those the statement itself deletes**. The validator adds what the statement creates, so the sum is the number after the statement, and a relationship that is replaced in one statement (`DELETE r CREATE ...`) is not counted twice. Without that exclusion such a statement would be rejected although one relationship is left; this is the one point where the call does more than Thesis B's wording ("in the graph before the statement") asks; Thesis B agreed on 29 November 2026 (only the tool leaves these out, the validator does not). In RDF it counts the triples from `key` with that predicate to another resource; text under the same predicate is a value and is not counted.

**On the RDF side `changes` has the same shape.** A node is a subject with a class or a literal value, named by its IRI (a blank node by `_:` and the label the store keeps); a relationship is a triple whose object is a resource, named by its N-Triples line; the values hung on it with the annotation form (`s p o {| q v |}`) are its properties. A class or predicate inside the schema's namespace (`namespace` in `declaration.json`) is given by its local name, `rdfs:label` as `label`, and **any other IRI in full**, so that a name from another vocabulary is not taken for the schema's name. A typed value is `{"value", "datatype", "datatype_iri"}` with `datatype` in the validator's words (`integer`, `decimal`, `boolean`, `date`, `datetime`, `duration`); a datatype outside that list has only `datatype_iri` and is checked as text. `triples: {added, removed}` holds the exact change as canonical N-Triples lines. `ends` has `exists` for every end: whether it is a node of the graph. `lookup.entity_exists(key)` answers the same for a checker that asks.

The tool contains no rule of its own. `"checker": "none"` in the configuration lets everything pass; `"package.module:factory"` loads a checker. Thesis B's validator is loaded with `"checker": "validator.checker:checker"` and the tool started with `PYTHONPATH=experiments/thesis-b`; it reads the schema of the cell from `schemas/treatments/<realisation>/declaration.json` (`KG_VALIDATOR_ROOT` names the repository root when the two are not in one checkout). In mode `log_only` faults are recorded and the write is kept.

## Snapshot, hash and restore

With a snapshot folder (`snapshot_dir` in the configuration; without one nothing of this happens) the tool writes the cell's graph out **whenever a unit closes**, and hashes it. This is the "graph-state hash and store snapshot after every unit" of the decision on run order and isolation (4 November 2026).

- **The file** is `<snapshot_dir>/<cell>/<number>-<unit>.<pg.jsonl | nt>.gz`, and `<snapshot_dir>/<cell>/index.jsonl` lists every snapshot of the cell: number, time, reason, run, unit, hash, size, file.
  - Property graph: one JSON object per node and then per relationship, each group ordered by element id, keys in alphabetical order: `element_id`, `kind`, `labels` (sorted) or `type`, `start`, `end`, and `properties`. A value JSON has no form for is an object with `@type`: `DATE`, `LOCAL DATETIME`, `ZONED DATETIME`, `LOCAL TIME`, `ZONED TIME` and `DURATION` with the store's own spelling under `value`; `POINT` with `srid` and `coordinates`; `FLOAT` for a number that is not finite. `120` and `120.0` stay apart.
  - RDF: the default graph as canonical N-Triples lines (values in their normal form, a blank node as `_:` and the label the store keeps), sorted by code point, which is the order of `LC_ALL=C sort`. Read from the store, not from the tool's list; if the two differ the list is read again and `list_rebuilt` is written.
- **The hash** (`graph_sha256`) is the SHA-256 of the unpacked file: `zcat <file> | sha256sum`. The file is packed without a time stamp, so the same graph gives the same file, byte for byte. In the property graph the hash covers the element ids: it names a state of this store, not a graph up to renaming.
- **Where it is recorded:** the answer to closing the unit (`DELETE /cells/<cell>/unit` answers `{"snapshot": {...}, "fault": ...}`), the `unit_close` entry of the record (`graph_sha256`, `snapshot`), a `snapshot` entry, and the index. `POST /cells/<cell>/snapshot` takes one outside a unit: the state a pass starts from.
- **A snapshot that fails** (the store does not answer) does not keep the unit open: the answer holds `{"error": ...}`, `snapshot_failed` is written to the warnings, and the driver stops the cell.
- **Cost,** measured on the development stores on 28 November 2026: 30,000 nodes and 50,000 relationships take 2.3 s and 0.9 MB packed (21 MB as text); 200,000 triples take 1.3 s and 1.0 MB packed. Both graphs were generated and repeat themselves, so real graphs will pack worse. A cell of about a thousand units writes about a thousand files that grow to that size.

**Restore.** `POST /cells/<cell>/restore` with `{"file": "<a file of the index>", "void": {...}}` makes the graph equal to that snapshot again; no unit may be open. It is for a unit that crashed and is run again, and for a cell that goes on after its machine went down. `void` says what is given up (unit, run of the unit, reason) and goes into the `restore` entry of the record, so that the write attempts of a run that was given up can be told from those that count.

- The file is checked against the hash the index holds for it. The graph is brought back **by the difference** between the two: what the snapshot does not hold is deleted, what the graph lacks is created again, what differs is set back. Then the store is read again and compared with the snapshot, line by line (`verified`), and a new snapshot is taken.
- **RDF:** a triple has no id, so the graph is then the very same graph, blank node labels included, and the new snapshot has the hash of the old one.
- **Property graph:** an element that is in both keeps its element id. One that had been deleted comes back under a **new** element id, because the store gives out ids itself; `id_map` in the answer and in the record names the old and the new id, and the proof compares with the new ids in the place of the old ones. After a unit that deleted nothing the new snapshot has the hash of the old one; after one that deleted something it does not, and the record says why. Entries of earlier units that name a deleted and restored element by its old id are read through the map.
- **Cost,** same measurement: a restore of what one unit changed takes about 10 s on the property graph and 4 s on RDF at the sizes above, nearly all of it the three readings of the whole graph; creating all 80,000 elements again in an empty store takes 10 s, all 200,000 triples 5 s.
- **A unit that is run again** is opened with `"attempt": 2`. The tool then names its writes `<unit>-a2-w001` and so on, the `unit_open` and `unit_close` entries carry `unit_attempt`, and the snapshot file is `<number>-<unit>-a2`. Which units are run again is the driver's rule ([`../lane/cell_loop.py`](../lane/cell_loop.py)): one that crashed, once; never one that the agent's own limits stopped.

## The record

Every call is appended to `<log_dir>/<cell>.jsonl`, in order. A write attempt is an `insert_attempt` with the fields of the shared minimum log that the tool can know: `ts`, `run_id`, `unit_id`, `source_id`, `stratum` (from the open unit), `item_id`, `retry_index`, `tool_name`, `payload_sha256`, `evidence` (`quote`, `locator`), `validator_mode`, `validator_result`, `rejections`, `engine_result`, `engine_error`, `element_ids`, `accepted`, `latency_ms`; plus the full `statement`, the `changes`, and the checker's `observations` and `validator_not_checkable`. In RDF a triple has no id, so `element_ids` holds the SHA-256 of each written triple as one canonical N-Triples line (the lines themselves are under `changes.triples.added`); for `already_present` it names the triples that were already there. In the property graph an `already_present` write names the nodes and relationships the statement returned, if it returned any (see open point 4). `attempt_id`, `call_id` and `step_index` belong to the model call and are joined from the agent framework's records. Other record types: `graph_read`, `statement_error`, `refused`, `unattributed_write`, `hook_missing`, `warning`, `unit_open`, `unit_close` (both with `unit_attempt`; `unit_close` also with `fault`, `graph_sha256` and `snapshot`), `snapshot`, `restore`.

The harness opens a unit before each job (`POST /cells/<cell>/unit`) and closes it afterwards; without an open unit the tool runs nothing. The answer to closing says whether the unit had a fault (`fault`: a write nobody checked, so the unit has to be run again) and names the snapshot.

## Deleting, and the warnings file

An agent may delete and change what earlier units wrote (decided 16 November 2026). Without that an early mistake could not be corrected and every later unit would have to build around it. Nothing about a delete is rejected. Every delete is in the record with the ids of what went, so a fact that was stored and later removed can be told from one that was never stored.

What a person should look at is appended to `<log_dir>/warnings.jsonl`, one file for all cells, and printed on standard error. A warning never changes what the agent is told or what is stored.

| `kind` | When |
|---|---|
| `bulk_delete` | one statement deleted at least `warn_deleted` elements (default 25); the warning says how many of them earlier units wrote and how large the graph is afterwards. Neo4j counts nodes and relationships, **Fuseki counts triples**, so the same number is reached sooner there: a node with four values is five triples |
| `unattributed_write` | a write reached the store without passing the tool; it was undone (Fuseki: `undone` says whether that worked) |
| `hook_missing` | Neo4j: a write was committed without being checked; the unit has to be repeated |
| `log_missing`, `undo_failed`, `tool_fault` | Fuseki: the store took a statement and logged nothing, a rejected statement could not be taken out, or the tool itself failed after the store had taken a statement (which is then taken out); the unit has to be repeated |
| `list_rebuilt` | Fuseki: the tool's list had another size than the store and was read from the store again |
| `settle_mark_missing` | Fuseki: the tool started on a change log without its mark and took everything in it as kept |
| `checker_fault` | the checker raised an error; nothing was stored |
| `snapshot_failed` | the graph could not be written out when a unit closed; the driver stops the cell |
| `restore_failed` | a restore raised an error, or the graph was not equal to the snapshot afterwards; the graph may be in between and a person has to look |

## Open

1. **RDF: a reference to nothing.** Closed on 25 November with validator 0.3.0. In the property graph a relationship cannot point to a node that is not there. In RDF it can: `d:rule :ROUTES_TO d:nowhere` is a valid triple. The tool says whether an end exists (`ends[..].exists`, `lookup.entity_exists`), the validator asks, and the write is refused as CS3 on both sides. A test holds it.
2. **Agent framework.** The tool speaks plain HTTP. It still has to be offered to the agent as a tool.
3. **`engine_result` of a rejected write.** The shared log says `not_sent`. Here the store ran the statement and undid it; the record uses `not_sent` in the sense "not kept".
4. **`already_present` for a statement.** Used when a writing statement changed nothing, also when it created something and removed it again. A statement that creates a second copy of something is a change and goes to the checker. **Its `element_ids` in the property graph are complete only when the statement returns what it found.** The shared log asks that `element_ids` of such a write name the elements that were already there (rule 9). The RDF side can: the change log names every triple a statement wrote, also one that was there. Neo4j tells the tool only what a statement changed, so for a `MERGE` that found everything it tells nothing. Since 22 November the tool takes the element ids from the rows the statement returned (`MERGE (m:Material {uid: ...}) RETURN m`) and checks that they are in the graph; a statement that returns nothing leaves `element_ids` empty, which the log's checker reports. Closing the gap needs either a line in the prompt asking for a `RETURN` on a write, or the rule relaxed for the property graph. **Decided 23 November: the rule is relaxed for the property graph** (to agree with Thesis B, whose log schema it is); the prompt asks for no `RETURN`, and the tool keeps taking the ids from returned rows when there are any.
   **Since 10 December 2026, property graph:** a statement that creates an exact copy is no longer handed to the checker. The commit hook asks the cell whether a created node repeats a node of the graph (same labels, same properties, and it carries an identifying value of its type) or a created relationship repeats one between the same two nodes (same type, same properties). If so, the whole statement is undone and the answer is `already_present` with `already_there`: the element id of what is there, with its labels and properties or its type. A statement that also wrote something new stores nothing either; the message says so and asks for the rest again under the same id, and that resend counts as no correction. In the record the attempt has `engine_result: already_present`, `accepted` true when the statement did nothing else and false when the rest was lost with it, and `element_ids` naming what was there. Which properties identify a node type comes from the schema declaration (`declared.identifying_properties`: the declared identifier, else the unique properties, for raw triples `Entity.name`); the bundle writes them into the cell's configuration as `identifying`. A node type without any is never a repeat (the `Assertion` nodes of raw triples), and a cell without `identifying` behaves as before. Limits: a value the hook hands over in another form than the store keeps it (a date, a time, a point) never compares equal, so a copy that carries one is not recognised and goes to the checker as before; the same name with other properties is not a repeat. This is write rule CS7 as settled on 15 November 2026; in RDF the store does the same by itself for a repeated triple.
5. **Uniqueness.** When the constraints of a schema file are also created in Neo4j, the store itself refuses a duplicate and the agent sees the store's message, not the validator's.
6. **Accounts.** The refusal of schema and set-up commands is a check on the text. In the runs the account of a cell must not have the right to run them.
7. **One database per cell.** The hook is installed per database; tried on one database.
8. **A limit on deleting.** Today a large delete is only reported. Whether a statement that deletes more than a fixed number of elements should be rejected, and at which number, is to be decided from the pilot before the freeze on 23 November.
9. **"Stored, later removed".** The record allows this figure per cell; it is not yet part of the technique's tables.
10. **RDF: blank nodes.** The annotation form makes a blank node for every value on a relationship, and an agent may write `[]`. The hash of such a triple uses the label the store keeps for the node, which is stable in the store. An exporter gets the same hash only if it reads the labels the same way (`store_label` decodes the store's N-Triples output).
11. **RDF: the window before an undo.** A rejected statement is in the graph for the time of one commit, and a write past the tool until the tool looks next. Nothing in a run can read the graph in that window except through the tool, which runs one statement at a time; an export or snapshot has to be taken through the tool's lock or while no unit is open. The tool's own snapshot is taken under that lock.
12. **RDF: the normal form of values** rests on what Fuseki 6.2.0 did in a test with 37 spellings. The store's limits for keeping a number by value (how large, how precise) are taken from that test and from the store's documentation, not from every case. If the tool's list and the store ever differ, the list is read from the store again and `list_rebuilt` is written; that warning means this table has a gap.
13. **RDF: the tool's list is in memory,** and starting the tool reads the whole change log. Measured with 200,000 triples in one cell: about 60 MB (300 bytes per triple), 1.2 s to start the tool on that log (24 MB). Twelve such cells in one tool are well under a gigabyte. The log only grows: it also holds every rejected statement and its undo.
14. **RDF: one Fuseki per cell.** The configuration serves one dataset, `cell`. Several logged datasets in one Fuseki would work the same way with one file each; not tried.
15. **The querying role** needs two tools that only read (to look, and `answer` to hand in), on both sides; not built.
16. **Element ids after a restore (property graph).** A restored element that had been deleted has a new id, and Neo4j may give the id of a deleted element to a later one. An entry of the record names an element by the id it had when the entry was written; whoever joins entries to a later graph has to read the `restore` entries in between (`id_map`). Nothing in the scoring does that yet.
17. **A restore is made of statements of the harness.** They pass the commit hook unchecked, as every statement of the harness does, and are not write attempts. A restore that fails half way leaves the graph in between; `restore_failed` says so and the driver stops the cell.
18. **How many snapshots are kept.** All of them. Whether every file is kept to the end of a run or only every n-th (the hash of every unit stays in the record either way) is not decided.
19. **Not yet through the agent framework.** Snapshot, restore and the driver's rule for a crashed unit are tested against the stores and with a stand-in for the framework. No job has run with them.
