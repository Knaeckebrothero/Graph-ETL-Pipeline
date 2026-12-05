# The thesis workspace image

The container every construction job works in: SRW 0.5.0's full workspace image plus what an agent might want for turning a text unit into a graph of either kind, because the workspace has **no internet** at run time (decided on 4 November, confirmed on 4 December 2026). The job names it through the template `thesis-workspace` (`template.yaml`; job file `../job/construction.json`).

```bash
experiments/harness/workspace/build.sh lock     # resolve the package lists against the base; writes the .lock files
experiments/harness/workspace/build.sh build    # build from the .lock files; check.py runs inside the build
experiments/harness/workspace/build.sh push     # publish on GHCR, tagged with the commit (the workflow does both)
```

| File | Content |
|---|---|
| `Dockerfile` | The image: base, system tools, Python and Node packages, Jena, NLTK data, `run_query`, settings |
| `requirements.in` | The Python packages, grouped, with the rule and the sources of the list |
| `requirements.lock` | What `lock` resolved: every added Python distribution with its version (the build installs exactly this) |
| `base-packages.txt` | The base's own Python packages; the build leaves them as they are, and a check proves it |
| `apt-packages.txt`, `npm-packages.in`, `npm-packages.lock` | System tools; Node packages and their resolved versions |
| `jena.lock` | Version and SHA-512 of Apache Jena's command-line tools |
| `check.py` | The checks the build runs as its last steps |
| `template.yaml` | The SRW workspace template, with the resources |
| `image/` | The package lists of the finished image (`pip freeze`, `dpkg`, `npm ls`), copied out by `build` |

## The base

`ghcr.io/superhuman-remote-worker/srw-workspace@sha256:e451dc97…` (SRW 0.5.0, tag `sha-0fc794d`, the full variant). It is the framework's own standard image, not a selection of ours, and it is the only 0.5.0 workspace image already on the university server's node: an image built on it adds only its own layers to the node's system disk, which has about 10 GB to spare (server session, 4 December). The base already has Python 3.12 with pandas, numpy, scipy, matplotlib, the office and PDF libraries, Java 21, Node.js 22, compilers, pandoc, poppler, git, `cypher-shell` and `psql`, and Chromium. The base's database clients stay: the agent has neither the store's address nor its password, and every graph access goes through the tool.

## The rule for what goes in

Your words of 4 December: "If we install a few more packages the agents don't use than that's not a loss, an agent who would want a specific capability but would have to write it himself or can't use it because of that would be a loss." And: tools for one database type go into every cell, and packages that carry knowledge of the world are fine.

1. **What agent sandboxes commonly ship:** the Python packages in at least three of the published lists (Anthropic's code execution tool, E2B's code-interpreter template, AWS Bedrock AgentCore, Google's Gemini code execution, Jupyter's scipy-notebook, a community `pip list` of ChatGPT's sandbox; read on 4 December 2026), where the base lacks them.
2. **What a script might want for this task:** graphs of both kinds (networkx; the Neo4j driver, a Cypher builder, an embedded Cypher engine and Neo4j's own Cypher syntax checker; rdflib, an embedded SPARQL store with RDF 1.2, SHACL, OWL-RL, Jena's command-line tools in the version of the cells' Fuseki); German and English text (spaCy with a German and an English model, NLTK with its data, lemmatisers, tokenisers, spell checking, language detection); names and fuzzy matching; dates, numbers and units in German forms; tables and delimited text.
3. **Left out on purpose:** machine-learning frameworks (torch, tensorflow, jax), image, audio and video stacks, TeX and LibreOffice. The units are plain text, and those weigh gigabytes on the node's system disk.
4. **Data a package would fetch on first use is fetched at build time** (spaCy models, NLTK and TextBlob data). Without internet it could not be fetched later.

## What it weighs

The image in use (the workflow's build of 5 December, id `sha256:4b36f936…`) is 6.93 GB unpacked, the same as the workstation's build of 4 December. The base accounts for 5.02 GB and is already on the node; the thesis layers add about 1.9 GB:

| Layer | Unpacked |
|---|---|
| Python packages (133 distributions) | 1.54 GB |
| NLTK and TextBlob data | 173 MB |
| Node packages (Neo4j's Cypher language service, sparqljs, n3) | 105 MB |
| System tools | 58 MB |
| Apache Jena 6.2.0 | 28 MB |

The largest single packages: `lingua-language-detector` 292 MB, `polars` 164 MB, `spacy` 128 MB, `sympy` 73 MB, `duckdb` 66 MB, `statsmodels` 63 MB, the German spaCy model 60 MB, `wordfreq` 58 MB.

**Checked in the build** (`check.py`, 179 checks): every added distribution imports, the base's own packages are unchanged, the spaCy models, NLTK and TextBlob data work offline, rdflib parses SPARQL, pyoxigraph stores an RDF 1.2 annotation, kuzu runs Cypher in memory, Jena, `cypher-shell`, `rapper` and `roqet` answer, the Node packages load (Neo4j's `lintCypherQuery` included), the system tools are there, `run_query` answers, the agent has no `sudo`, and the settings reach `/etc/environment`. Then SRW's `assert-workspace-contract`. `check.py` is removed after it ran, so the agent cannot read it; that `run_query --help` names no word of the domain is checked by the database tool's tests, which read the same file.

**Checked by hand as the agent's user, without network** (`podman run --network none --user agent-host`, `/etc/environment` loaded): temporary files go to `/home/agent-host/.tmp`; `pip install` gives up after 1 s and `npm install` at once; `run_query` without a tool says so in its answer; Jena 6.2.0 and the German spaCy model answer; there is no `sudo`.

## Settings for a workspace without internet

- **Node finds the global packages:** `NODE_PATH` is `/usr/lib/node_modules`, so a script's `require` finds them.
- **Scratch files on the job's volume:** `TMPDIR` is `/home/agent-host/.tmp`, seeded into every job's fresh home. Without it, temporary files land in the container's own layer, which lives on the node's system disk.
- **pip and npm fail at once** (`PIP_DEFAULT_TIMEOUT=5`, `PIP_RETRIES=0`, `npm_config_offline=true`) instead of waiting for a network that is not there. An attempt to install is visible in the job's records.
- **No `sudo`:** SRW's container workspaces give the agent none; the job also sets `shell.sudo_action: block`.

## Resources (`template.yaml`)

2 CPU and 4 GiB, reserved as much as allowed, so that no workspace is evicted for memory and every job gets the same CPU; 16 executors then reserve 32 cores and 64 GiB of a machine with 128 threads and 755 GB. The volume's 10 GiB is a label on the server's `local-path` storage, not a cap. The container's own layer cannot be capped from the template; a namespace `LimitRange` with an `ephemeral-storage` limit would do it (on the administrator's list).

## How it is built and published

**By the repository's workflow** (`.github/workflows/thesis-workspace.yml`, your proposal of 5 December): on every push that changes this folder or `run_query`, and on demand, GitHub builds the image from the committed files with `build.sh build` (the checks are part of the build), keeps the image's package lists as an artifact of the run, and publishes it with `build.sh push` as `ghcr.io/knaeckebrothero/graph-etl-pipeline/thesis-workspace`, tagged with the first 12 characters of the commit. The run's summary gives the digest; `template.yaml` pins it, so a later build never replaces the image of a running pass unnoticed. The log of every build is on GitHub, beside the files it was built from.

**Public.** The package the workflow created on 5 December came out public and linked to the repository, without a switch in its settings (GitHub's documentation says a package does not take over the repository's visibility; for this one it did). An anonymous pull works. The node then pulls it from `ghcr.io` like SRW's own images, without a pull secret.

**In use:** `ghcr.io/knaeckebrothero/graph-etl-pipeline/thesis-workspace@sha256:cd223674ece1d74e6351df10b7fb07c79f1afbce91018283eb87783489a28df4`, built from commit `84d07ca` on 5 December 2026 (run 47501738693; image id `sha256:4b36f936…`, 6.93 GB unpacked, every check passed).

A first image was built on the workstation on 4 December and pushed by hand as `ghcr.io/knaeckebrothero/thesis-workspace` (private); the workflow's image superseded it, and it was deleted on 5 December.

Nothing in the image is secret: the base is public, and the thesis adds packages, Jena, `run_query` and the lists of what is installed. The build's checks are removed from the image after they ran, and no word of the domain is in what the thesis adds.

Without a registry the image can also go over as an archive (`build.sh save`), imported into k3s's containerd as root. What each job actually ran is in its run record (the image digest of every container of the workspace pod).
