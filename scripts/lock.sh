#!/usr/bin/env bash
# Regenerate the lock files (every transitive dependency pinned, with hashes). Run after editing a
# requirements*.txt, then commit the .lock files. CI fails if they are out of date.
set -euo pipefail
cd "$(dirname "$0")/.."
for name in requirements requirements-spark requirements-web requirements-dev; do
  uv pip compile "$name.txt" --universal --python-version 3.11 --generate-hashes \
    --quiet --no-header -o "$name.lock"
done
