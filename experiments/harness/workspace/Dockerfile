# Workspace image of the thesis runs (from 4 December 2026). Thesis-only, not part of SRW. Built by build.sh.
# SRW 0.5.0's full workspace image plus: system tools (apt-packages.txt), Python packages (requirements.lock,
# resolved against the base's own packages, which stay as they are), Node packages (npm-packages.lock),
# Apache Jena's command-line tools in the version of the cells' Fuseki, the data NLTK and TextBlob would
# fetch on first use, run_query as a Python module and a shell command, and settings for a workspace
# without internet. The agent's commands run over SSH as agent-host; /etc/environment is how a setting
# reaches them (write-agent-environment).
ARG BASE
FROM ${BASE}
ARG JENA_VERSION
ARG JENA_SHA512
ARG SOURCE
ARG REVISION
LABEL org.opencontainers.image.source="${SOURCE}" \
      org.opencontainers.image.revision="${REVISION}" \
      org.opencontainers.image.title="thesis-workspace" \
      org.opencontainers.image.description="Workspace of the thesis runs: SRW 0.5.0's full workspace plus packages for text, tables and graphs; no internet at run time"

COPY apt-packages.txt requirements.lock base-packages.txt npm-packages.lock /opt/thesis/

# System tools: apt installs system-wide.
RUN apt-get update \
    && grep -v '^#' /opt/thesis/apt-packages.txt | xargs apt-get install -y --no-install-recommends \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Python packages: exactly the lock, nothing resolved here; the base's packages are not touched.
RUN pip install --no-cache-dir --no-deps -r /opt/thesis/requirements.lock

# Data that would be fetched on first use: NLTK (sentence splitting, stop words, the corpora TextBlob uses).
RUN python3 -m nltk.downloader -q -d /usr/share/nltk_data \
        punkt_tab stopwords wordnet omw-1.4 averaged_perceptron_tagger_eng brown conll2000 movie_reviews \
    && rm -f /usr/share/nltk_data/*/*.zip

# Node packages: system-wide, with the agent's npm prefix unset for the install.
RUN grep -v '^#' /opt/thesis/npm-packages.lock | xargs env -u npm_config_prefix npm install -g --no-fund --no-audit \
    && npm cache clean --force

# Apache Jena's command-line tools (riot, arq, qparse, uparse, shacl): the parser family of the cells' Fuseki.
RUN curl -fsSL -o /tmp/jena.tar.gz "https://archive.apache.org/dist/jena/binaries/apache-jena-${JENA_VERSION}.tar.gz" \
    && echo "${JENA_SHA512}  /tmp/jena.tar.gz" | sha512sum -c - \
    && tar -xzf /tmp/jena.tar.gz -C /opt \
    && rm /tmp/jena.tar.gz \
    && ln -s "/opt/apache-jena-${JENA_VERSION}" /opt/jena \
    && rm -f /opt/jena/bin/*.bat \
    && for tool in /opt/jena/bin/*; do ln -s "$tool" "/usr/local/bin/$(basename "$tool")"; done

# run_query: the database tool from a script or the shell, as a command and as a Python module.
COPY run_query.py /usr/local/bin/run_query
RUN chmod 755 /usr/local/bin/run_query \
    && cp /usr/local/bin/run_query /usr/local/lib/python3.12/dist-packages/run_query.py

# The package lists of the finished image, for the record.
RUN pip freeze > /opt/thesis/pip-freeze.txt \
    && dpkg-query -W -f '${Package}=${Version}\n' > /opt/thesis/dpkg.txt \
    && env -u npm_config_prefix npm ls -g --depth=0 > /opt/thesis/npm-global.txt

# A workspace without internet: scratch files on the job's volume, not in the container's layer on the
# node's system disk; pip and npm fail at once instead of waiting for a network that is not there.
# (The folder is also made in the image itself, for the build's own steps; at run time the volume covers it.)
RUN mkdir -p /etc/skel.agent-host/.tmp /home/agent-host/.tmp \
    && chown agent-host:agent-host /etc/skel.agent-host/.tmp /home/agent-host/.tmp
ENV TMPDIR=/home/agent-host/.tmp \
    JENA_HOME=/opt/jena \
    NODE_PATH=/usr/lib/node_modules \
    PIP_DEFAULT_TIMEOUT=5 \
    PIP_RETRIES=0 \
    npm_config_offline=true
RUN /usr/local/bin/write-agent-environment TMPDIR JENA_HOME NODE_PATH PIP_DEFAULT_TIMEOUT PIP_RETRIES npm_config_offline

# The checks run once and are not left in the image for the agent to read.
COPY check.py /tmp/check.py
RUN python3 /tmp/check.py && rm /tmp/check.py

# Last step: fail the build if the image no longer meets SRW's workspace contract.
RUN /usr/local/bin/assert-workspace-contract
