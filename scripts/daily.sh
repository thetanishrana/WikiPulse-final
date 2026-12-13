#!/usr/bin/env bash
# The daily maintenance in one command (run it once a day from the repo root):
#   1. fill topic_id and country on alerts that missed it while Wikidata was unreachable
#   2. rebuild the baselines from complete days and restart the detector
#   3. export a fresh data snapshot to snapshots/ (publish it as a GitHub release for the team)
set -euo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
.venv/bin/python -m streaming.enrich_alerts --run-id live
./scripts/refresh_baselines.sh
.venv/bin/python -m common.snapshot export "snapshots/wikipulse-$(date -u +%F).tar.gz"
