#!/usr/bin/env bash
# End-to-end test of the streaming job on converted history: replay -> Kafka -> Spark job -> MongoDB, compared with the
# pandas replay of the same events (eval/system_check.py). Everything it creates is its own: topic events.systest,
# run id "systest", checkpoint data/checkpoints/systest. The live run is never touched, and it cleans up after itself.
#
#   scripts/system_test.sh [--start 2026-11-15] [--end 2026-11-17] [--cap 50000] [--keep]
#
# Needs: Docker (Kafka and MongoDB are started if they are not running), JDK 17 or 21, the history table
# (data/events_history) and baselines learned before the replayed days (data/baselines_nov, see docs/numbers.md).
# Ends with "SYSTEM TEST OK" or "SYSTEM TEST FAILED: <reason>". About 3 minutes for three days.
set -euo pipefail
cd "$(dirname "$0")/.."

START=2026-11-15; END=2026-11-17; CAP=50000; KEEP=0
EVENTS=data/events_history; BASELINES=data/baselines_nov
RUN_ID=systest; TOPIC=events.systest; CHECKPOINT=data/checkpoints/$RUN_ID; LOG=$(mktemp -t systest_detector)
while [ $# -gt 0 ]; do
  case "$1" in
    --start) START="$2"; shift 2 ;;
    --end) END="$2"; shift 2 ;;
    --cap) CAP="$2"; shift 2 ;;
    --keep) KEEP=1; shift ;;
    -h|--help) sed -n '2,10p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

fail() { printf '\nSYSTEM TEST FAILED: %s\n' "$*" >&2; exit 1; }
PY=.venv/bin/python
if [ -z "${JAVA_HOME:-}" ] && [ -x /usr/libexec/java_home ]; then JAVA_HOME="$(/usr/libexec/java_home -v 21)"; export JAVA_HOME; fi
kt() { docker exec wikipulse-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:19092 "$@"; }
mongo() { docker exec wikipulse-mongo mongosh --quiet wikipulse --eval "$1"; }
DETECTOR_PID=""

cleanup() {
  [ -n "$DETECTOR_PID" ] && kill -TERM "$DETECTOR_PID" 2>/dev/null || true
  if [ "$KEEP" = 0 ]; then
    mongo "db.alerts.deleteMany({run_id: '$RUN_ID'}); db.heartbeat.deleteMany({_id: '$RUN_ID'})" >/dev/null 2>&1 || true
    kt --delete --if-exists --topic "$TOPIC" >/dev/null 2>&1 || true
    rm -rf "$CHECKPOINT"
  fi
}
trap cleanup EXIT

[ -d "$EVENTS" ] || fail "no history at $EVENTS (download the history-2026-11 release, see docs/numbers.md)"
[ -d "$BASELINES" ] || fail "no baselines at $BASELINES (python -m batch.baselines --input $EVENTS --end <the first replayed day> --output $BASELINES)"
docker info >/dev/null 2>&1 || fail "Docker is not running"

echo "== Starting Kafka and MongoDB"
docker compose up -d --wait kafka mongo >/dev/null
docker compose up kafka-init mongo-init >/dev/null 2>&1 || fail "creating the topics or MongoDB indexes failed"

echo "== Resetting run '$RUN_ID'"
mongo "db.alerts.deleteMany({run_id: '$RUN_ID'})" >/dev/null
kt --delete --if-exists --topic "$TOPIC" >/dev/null
for _ in $(seq 60); do kt --list | grep -qx "$TOPIC" || break; sleep 1; done
rm -rf "$CHECKPOINT"
kt --create --topic "$TOPIC" --partitions 3 --replication-factor 1 >/dev/null || fail "could not create $TOPIC"

echo "== Replaying $START to $END from $EVENTS into $TOPIC"
END_EXCL=$("$PY" -c "import datetime as d; print(d.date.fromisoformat('$END') + d.timedelta(days=1))")
"$PY" -m eval.replay --input "$EVENTS" --start "$START" --end "$END_EXCL" --topic "$TOPIC" 2>&1 | tail -1
SENT=$(docker exec wikipulse-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic "$TOPIC" \
  | awk -F: '{s+=$3} END {print s}')
echo "events in the topic: $SENT"

echo "== Running the streaming job (batches of at most $CAP events)"
"$PY" -m streaming.detect --run-id "$RUN_ID" --events-topic "$TOPIC" --starting-offsets earliest \
  --baselines-path "$BASELINES" --no-wikidata --trigger-seconds 1 --max-offsets-per-trigger "$CAP" >"$LOG" 2>&1 &
DETECTOR_PID=$!

# Done when the job's last completed batch has read to the end of the topic (read from its own checkpoint).
caught_up() {
  "$PY" - "$CHECKPOINT" "$TOPIC" "$SENT" <<'PYEOF'
import json, sys
from pathlib import Path
root, topic, want = Path(sys.argv[1]), sys.argv[2], int(sys.argv[3])
commits = [int(p.name) for p in (root / "commits").glob("*") if p.name.isdigit()] if (root / "commits").exists() else []
if not commits:
    sys.exit(1)
lines = (root / "offsets" / str(max(commits))).read_text().splitlines()
offsets = next((json.loads(l)[topic] for l in lines if l.startswith("{") and topic in l), {})
sys.exit(0 if sum(offsets.values()) >= want else 1)
PYEOF
}
for i in $(seq 360); do
  kill -0 "$DETECTOR_PID" 2>/dev/null || { tail -5 "$LOG" >&2; fail "the streaming job exited early (log: $LOG)"; }
  caught_up && break
  [ "$i" = 360 ] && fail "the job did not read the whole topic within 30 minutes (log: $LOG)"
  sleep 5
done
sleep 3
kill -TERM "$DETECTOR_PID"; wait "$DETECTOR_PID" 2>/dev/null || true; DETECTOR_PID=""
grep -q "OutOfMemoryError" "$LOG" && fail "the streaming job ran out of memory (log: $LOG)"

echo "== Comparing with the pandas replay"
"$PY" -m eval.system_check --run-id "$RUN_ID" --events "$EVENTS" --baselines "$BASELINES" --start "$START" --end "$END" \
  || fail "the streaming job's alerts differ from the replay (see above)"
echo
echo "SYSTEM TEST OK: the streaming job and the replay agree on $START to $END."
