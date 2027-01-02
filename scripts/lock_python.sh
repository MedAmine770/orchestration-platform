#!/usr/bin/env bash
# Regenerates the hash-checked Python lock files after changing a pyproject.toml
# or requirements file. CI and the worker image install from these, so a package
# can't change under a version.
#
#   pip install uv && scripts/lock_python.sh
set -euo pipefail
cd "$(dirname "$0")/.."

# Used to build our own package, so it is locked like everything else.
build=$(mktemp)
trap 'rm -f "$build"' EXIT
echo 'setuptools==80.9.0' > "$build"

lock() {  # lock OUTPUT ARGS...
    local output=$1
    shift
    uv pip compile --quiet --universal --generate-hashes --python-version 3.12 --no-annotate \
        --custom-compile-command scripts/lock_python.sh --output-file "$output" "$@"
}
lock worker/requirements.lock worker/pyproject.toml "$build"
lock worker/requirements-test.lock --extra test worker/pyproject.toml "$build"
lock requirements-dev.lock requirements-dev.txt
lock tests/integration/requirements.lock tests/integration/requirements.txt worker/pyproject.toml "$build"
