"""The thesis job: read it from this folder, fill its slots, hash it.

    python3 experiments/harness/job/job.py show       # the job as the file has it, slots open
    python3 experiments/harness/job/job.py hash       # its hash, its slots and the hash of the file

`construction.json` holds everything the driver sends to SRW for one source unit (`body`) and the
driver's own settings for a job (`driver`: deadline, token stop, token report). A string that is
exactly "{{name}}" is a slot: the driver puts a value of any JSON type in its place for every job
(the unit's texts, the cell's project and connectors, the expert, the experiment's ids). Everything
else is sent as it stands. The hash is SHA-256 over `body` and `driver` with the slots open, as
canonical JSON (keys sorted, no spaces, UTF-8): the same for every job of a pass. What a single job
received is in SRW's run record of that job, which the driver saves beside the other records.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT = HERE / "construction.json"
SLOT = re.compile(r"^\{\{([a-z_]+)\}\}$")


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def slots(value: object) -> set[str]:
    """The names of the slots in a value, at any depth."""
    if isinstance(value, str):
        match = SLOT.match(value)
        return {match.group(1)} if match else set()
    if isinstance(value, dict):
        return set().union(*(slots(item) for item in value.values())) if value else set()
    if isinstance(value, list):
        return set().union(*(slots(item) for item in value)) if value else set()
    return set()


def fill(value: object, values: dict) -> object:
    """A copy of `value` with every slot replaced. Refuses a slot without a value and a value without a slot."""
    missing, unknown = slots(value) - set(values), set(values) - slots(value)
    if missing or unknown:
        raise ValueError(f"slots without a value: {sorted(missing)}; values without a slot: {sorted(unknown)}")

    def walk(item: object) -> object:
        if isinstance(item, str):
            match = SLOT.match(item)
            return copy.deepcopy(values[match.group(1)]) if match else item
        if isinstance(item, dict):
            return {key: walk(sub) for key, sub in item.items()}
        if isinstance(item, list):
            return [walk(sub) for sub in item]
        return item

    return walk(value)


def load(path: Path = DEFAULT) -> tuple[dict, dict]:
    """The job definition ({"body", "driver"}, slots open) and the record of it for pass.json."""
    raw = path.read_bytes()
    definition = json.loads(raw)
    job = {"body": definition["body"], "driver": definition["driver"]}
    if "{{" in json.dumps(job["driver"]):
        raise ValueError(f"{path.name}: the driver's settings have no slots")
    record = {"name": definition["name"], "version": definition["version"], "role": definition["role"],
              "sha256": sha256(canonical(job)), "slots": sorted(slots(job["body"])),
              "file": {path.name: sha256(raw)}}
    return job, record


def main(argv: list[str]) -> int:
    command = argv[1] if len(argv) > 1 else "hash"
    job, record = load()
    if command == "show":
        print(json.dumps(job, indent=1, ensure_ascii=False))
    elif command == "hash":
        print(json.dumps(record, indent=1))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
