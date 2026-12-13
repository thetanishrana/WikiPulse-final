#!/usr/bin/env bash
# Rebuild the baselines from all COMPLETE UTC days in the events archive and restart the detector
# so it loads them (it reads the table at startup). Run daily, e.g. from cron.
set -euo pipefail
cd "$(dirname "$0")/.."
if [ -z "${JAVA_HOME:-}" ] && [ -x /usr/libexec/java_home ]; then
  JAVA_HOME="$(/usr/libexec/java_home -v 21)"   # macOS: Spark needs JDK 17 or 21
  export JAVA_HOME
fi
.venv/bin/python -m batch.baselines --end "$(date -u +%F)"   # --end is exclusive: today's partial day is left out
docker compose restart detector
