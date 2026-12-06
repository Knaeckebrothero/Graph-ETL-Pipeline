"""The thesis expert: read it from this folder, put the persona in, hash what is sent.

    python3 experiments/harness/expert/expert.py show       # the inline expert as the driver sends it
    python3 experiments/harness/expert/expert.py hash       # its hash and the hashes of its files

`graph-builder.json` is the expert of the construction jobs. Its `inline` object is what goes into the
job body under `expert.inline`, except that a prompt given as {"file": ...} is replaced by the text of that
file, unchanged. The hash of the expert is SHA-256 over that assembled object as canonical JSON (keys
sorted, no spaces, UTF-8); it is the hash of what SRW receives, not of the files.
"""

from __future__ import annotations

import copy
import hashlib
import json
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT = HERE / "graph-builder.json"


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def load(path: Path = DEFAULT) -> tuple[dict, dict]:
    """The inline expert as it is sent, and the record of it for pass.json."""
    definition = json.loads(path.read_text(encoding="utf-8"))
    inline = copy.deepcopy(definition["inline"])
    prompts = inline["runtime"]["config"].get("prompts") or {}
    files = {path.name: sha256(path.read_bytes())}
    for key, value in list(prompts.items()):
        if isinstance(value, dict) and set(value) == {"file"}:
            source = path.parent / value["file"]
            data = source.read_bytes()
            prompts[key] = data.decode("utf-8")
            files[source.name] = sha256(data)
        elif not isinstance(value, str):
            raise ValueError(f"{path.name}: prompt {key!r} is neither text nor {{\"file\": ...}}")
    record = {"name": definition["name"], "version": definition["version"], "role": definition["role"],
              "sha256": sha256(canonical(inline)), "files": files}
    return inline, record


def main(argv: list[str]) -> int:
    command = argv[1] if len(argv) > 1 else "hash"
    inline, record = load()
    if command == "show":
        print(json.dumps(inline, indent=1, ensure_ascii=False))
    elif command == "hash":
        print(json.dumps(record, indent=1))
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
