#!/usr/bin/env bash
# The thesis workspace image: resolve its package lists, build it, check it.
#
#   experiments/harness/workspace/build.sh lock     # resolve the three lists against the base; writes the .lock files
#   experiments/harness/workspace/build.sh build    # build from the .lock files; the checks run inside the build
#   experiments/harness/workspace/build.sh push     # publish the image just built on GHCR, tagged with the commit
#   experiments/harness/workspace/build.sh save     # or write it to an archive for an import into k3s
#
# The published image is built by the workflow .github/workflows/thesis-workspace.yml (build, then push), from
# the committed files, with its log on GitHub. Locally the same steps serve for trying a change.
# Needs podman and, for lock and build, the internet (PyPI, GitHub, the npm registry, archive.apache.org).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
HARNESS="$(dirname "$HERE")"
# SRW 0.5.0's full workspace image (tag sha-0fc794d), pinned by digest: the only 0.5.0 workspace image already
# on the university server's node, so the thesis image adds only its own layers to the node's disk.
BASE="ghcr.io/superhuman-remote-worker/srw-workspace@sha256:e451dc9700b0c88f417c2cb95af9299f3d24ff6a16b3985c7414ed43ae55589f"
IMAGE="${IMAGE:-localhost/thesis-workspace:v1}"
REPOSITORY="https://github.com/Knaeckebrothero/Graph-ETL-Pipeline"
PUBLISHED="ghcr.io/knaeckebrothero/graph-etl-pipeline/thesis-workspace"   # a package of the thesis repository
REVISION="$(git -C "$HERE" rev-parse HEAD)$(git -C "$HERE" diff --quiet HEAD -- "$HERE" "$HARNESS/dbtool/client/run_query.py" || echo "-dirty")"
JENA_VERSION="6.2.0"            # the version of the cells' Fuseki

context="$(mktemp -d)"
trap 'rm -rf "$context"' EXIT
cp "$HERE"/{Dockerfile,requirements.in,apt-packages.txt,npm-packages.in,check.py} "$context"/
cp "$HARNESS/dbtool/client/run_query.py" "$context"/

case "${1:-}" in
lock)
    podman run --rm --user root --entrypoint bash -v "$context:/w:Z" "$BASE" -c '
        set -euo pipefail
        # the system tools first, as in the Dockerfile, so that the lock sees what the build will see
        apt-get update -qq && grep -v "^#" /w/apt-packages.txt | xargs apt-get install -y -qq --no-install-recommends >/dev/null
        pip freeze > /w/base-packages.txt
        pip install --no-cache-dir --quiet -c /w/base-packages.txt -r /w/requirements.in
        pip freeze > /w/after.txt
        grep -v "^#" /w/npm-packages.in | while read -r spec; do
            [ -n "$spec" ] || continue
            case "$spec" in @*@*) name="@${spec#@}"; name="${name%@*}";; @*) name="$spec";; *@*) name="${spec%@*}";; *) name="$spec";; esac
            echo "$name@$(npm view "$spec" version | tail -1)"
        done > /w/npm-packages.lock'
    comm -13 <(sort "$context/base-packages.txt") <(sort "$context/after.txt") > "$HERE/requirements.lock"
    cp "$context/base-packages.txt" "$context/npm-packages.lock" "$HERE"/
    curl -fsS "https://archive.apache.org/dist/jena/binaries/apache-jena-${JENA_VERSION}.tar.gz.sha512" \
        | awk -v v="$JENA_VERSION" '{print "JENA_VERSION=" v "\nJENA_SHA512=" $1}' > "$HERE/jena.lock"
    echo "requirements.lock: $(wc -l < "$HERE/requirements.lock") packages; npm-packages.lock:"; cat "$HERE/npm-packages.lock"
    ;;
build)
    cp "$HERE"/{requirements.lock,base-packages.txt,npm-packages.lock} "$context"/
    # shellcheck disable=SC1091
    . "$HERE/jena.lock"
    podman build --build-arg BASE="$BASE" --build-arg SOURCE="$REPOSITORY" --build-arg REVISION="$REVISION" --build-arg JENA_VERSION="$JENA_VERSION" --build-arg JENA_SHA512="$JENA_SHA512" \
        -t "$IMAGE" "$context"
    mkdir -p "$HERE/image"
    for list in pip-freeze.txt dpkg.txt npm-global.txt; do
        podman run --rm --entrypoint cat "$IMAGE" "/opt/thesis/$list" > "$HERE/image/$list"
    done
    podman image inspect "$IMAGE" --format '{{.Id}} {{.Size}}' | awk '{printf "image id sha256:%s, %.2f GB unpacked\n", $1, $2/1e9}'
    ;;
push)
    # The image just built and checked, not a new build. Tagged with the commit it was built from; the
    # template pins its digest. In the workflow the token is the workflow's own (GITHUB_TOKEN).
    case "$REVISION" in *-dirty) echo "uncommitted changes: commit first, so the tag names what was built" >&2; exit 1;; esac
    if [ -n "${GITHUB_TOKEN:-}" ]; then
        printf '%s' "$GITHUB_TOKEN" | podman login ghcr.io -u "${GITHUB_ACTOR:-knaeckebrothero}" --password-stdin
    else
        gh auth token | podman login ghcr.io -u knaeckebrothero --password-stdin
    fi
    podman tag "$IMAGE" "$PUBLISHED:${REVISION:0:12}"
    podman push --digestfile "$context/digest" "$PUBLISHED:${REVISION:0:12}"
    echo "published: $PUBLISHED:${REVISION:0:12}"
    echo "image: $PUBLISHED@$(cat "$context/digest")"
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        printf '### Thesis workspace image\n\nBuilt from `%s`.\n\nFor `template.yaml`:\n\n```\nimage: %s@%s\n```\n' \
            "$REVISION" "$PUBLISHED" "$(cat "$context/digest")" >> "$GITHUB_STEP_SUMMARY"
    fi
    ;;
save)
    out="${2:-$HERE/thesis-workspace-v1.tar}"
    podman save --format docker-archive -o "$out" "$IMAGE"
    sha256sum "$out"
    ;;
*)
    sed -n '2,10p' "$0"
    exit 2
    ;;
esac
