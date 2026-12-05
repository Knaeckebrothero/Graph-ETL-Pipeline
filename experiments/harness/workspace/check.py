"""Checks of the thesis workspace image, run as the last steps of its build (Dockerfile).

Every package of requirements.lock imports; the base's own Python packages are unchanged; the data that
would be fetched on first use is there; the tools of both graph kinds and the system tools answer;
run_query is on the shell path, importable and answers.
"""

from __future__ import annotations

import importlib
import importlib.metadata as metadata
import re
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path("/opt/thesis")              # the lists the Dockerfile copies there
failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"{'ok  ' if ok else 'FAIL'} {name}{': ' + detail if detail and not ok else ''}")
    if not ok:
        failures.append(name)


def run(*command: str) -> subprocess.CompletedProcess:
    return subprocess.run(command, capture_output=True, text=True, timeout=300)


def pins(path: Path) -> dict[str, str]:
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#")[0].strip()
        if not line:
            continue
        name, _, version = re.split(r"(==| @ )", line, maxsplit=1)
        out[name.lower().replace("_", "-")] = version.strip()
    return out


# 1. Every added distribution imports (its first top-level module).
modules = metadata.packages_distributions()
by_distribution: dict[str, list[str]] = {}
for module, distributions in modules.items():
    for distribution in distributions:
        by_distribution.setdefault(distribution.lower().replace("_", "-"), []).append(module)
added = pins(HERE / "requirements.lock")
for distribution in sorted(added):
    own = distribution.replace("-", "_")       # the module named like the distribution first, if there is one
    candidates = sorted((m for m in by_distribution.get(distribution, []) if not m.startswith("_")),
                        key=lambda m: (m.lower() != own, m))
    if not candidates:                      # a distribution with only scripts or data
        check(f"installed {distribution}", distribution in {d.metadata["Name"].lower().replace("_", "-")
                                                             for d in metadata.distributions()})
        continue
    try:
        importlib.import_module(candidates[0])
        check(f"import {candidates[0]} ({distribution})", True)
    except Exception as error:              # noqa: BLE001
        check(f"import {candidates[0]} ({distribution})", False, f"{type(error).__name__}: {error}")

# 2. The base's own packages are unchanged.
installed = {d.metadata["Name"].lower().replace("_", "-"): d.version for d in metadata.distributions()}
changed = {name: (version, installed.get(name)) for name, version in pins(HERE / "base-packages.txt").items()
           if installed.get(name) != version}
check("base packages unchanged", not changed, str(changed))

# 3. Data fetched at build time: spaCy models, NLTK, TextBlob.
import spacy  # noqa: E402

german = spacy.load("de_core_news_md")("Der Zug fährt ab dem 1. Januar 2027 jeden Morgen um acht Uhr.")
check("spaCy German model", len(list(german.sents)) == 1 and any(token.lemma_ for token in german))
check("spaCy English model", len(spacy.load("en_core_web_sm")("It applies from 1 January.")) > 3)
import nltk  # noqa: E402

check("NLTK sentence splitting (German)", len(nltk.sent_tokenize("Ein Satz. Noch ein Satz.", language="german")) == 2)
check("NLTK stop words (German)", "und" in nltk.corpus.stopwords.words("german"))
from textblob import TextBlob  # noqa: E402

check("TextBlob corpora", len(TextBlob("This is a sentence. Here is another one.").sentences) == 2)

# 4. Graph tools of both kinds.
import kuzu  # noqa: E402
import pyoxigraph  # noqa: E402
from rdflib.plugins.sparql import prepareQuery  # noqa: E402
from rdflib.plugins.sparql.parser import parseUpdate  # noqa: E402

prepareQuery("SELECT ?s WHERE { ?s ?p ?o }")
parseUpdate("INSERT DATA { <urn:a> <urn:b> <urn:c> }")
check("rdflib parses SPARQL", True)
store = pyoxigraph.Store()
store.update("INSERT DATA { <urn:a> <urn:b> <urn:c> {| <urn:d> 1 |} }")
check("pyoxigraph runs SPARQL update with an RDF 1.2 annotation", len(list(store.quads_for_pattern(None, None, None))) >= 2)
connection = kuzu.Connection(kuzu.Database(":memory:"))
connection.execute("CREATE NODE TABLE T(id STRING, PRIMARY KEY (id))")
connection.execute("CREATE (:T {id: 'a'})")
check("kuzu runs Cypher in memory", connection.execute("MATCH (t:T) RETURN count(t)").get_next()[0] == 1)
for command in (["riot", "--version"], ["qparse", "--help"], ["java", "-version"], ["cypher-shell", "--version"],
                ["rapper", "--version"], ["roqet", "--version"]):
    result = run(*command)
    check(" ".join(command), result.returncode == 0, (result.stderr or result.stdout)[-300:])
# Global Node packages are found through NODE_PATH, which /etc/environment gives the agent's shell.
script = ("const c = require('@neo4j-cypher/language-support'); new (require('sparqljs').Parser)()"
          ".parse('SELECT * WHERE { ?s ?p ?o }'); require('n3'); process.exit(typeof c.lintCypherQuery === 'function' ? 0 : 1)")
result = run("node", "-e", script)
check("Node packages load (Cypher syntax check, SPARQL parser, N3)", result.returncode == 0, result.stderr[-300:])

# 5. System tools.
for tool in ("bc", "file", "7z", "sqlite3", "mlr", "datamash", "xmlstarlet", "xmllint", "yq", "hunspell", "jq", "rg",
             "fdfind", "git", "pandoc", "pdftotext"):
    check(f"tool {tool}", shutil.which(tool) is not None)
check("hunspell German dictionary", Path("/usr/share/hunspell/de_DE.dic").exists())

# 6. run_query.
check("run_query on the shell path", shutil.which("run_query") == "/usr/local/bin/run_query")
import run_query  # noqa: E402,F401

# Its help text is checked for words of the domain by the database tool's tests (dbtool/tests/test_client.py),
# not here: the word list does not belong in an image the agent works in.
check("run_query --help answers", "passage" in run("run_query", "--help").stdout)
check("no sudo for the agent", run("su", "-s", "/bin/sh", "agent-host", "-c", "sudo -n true").returncode != 0)

# 7. The settings for a workspace without internet reach the agent's shell.
environment = Path("/etc/environment").read_text(encoding="utf-8")
for setting in ("TMPDIR=", "JENA_HOME=", "NODE_PATH=", "PIP_DEFAULT_TIMEOUT=", "PIP_RETRIES=", "npm_config_offline="):
    check(f"/etc/environment has {setting[:-1]}", setting in environment)
check("the agent's home gets a scratch folder", Path("/etc/skel.agent-host/.tmp").is_dir())

print(f"\n{len(failures)} failed" + (": " + ", ".join(failures) if failures else ""))
sys.exit(1 if failures else 0)
